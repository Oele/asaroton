//! Lifetime of a local destructive maintenance operation. SQL arbitrates the resource;
//! a kernel lock proves whether the worker holding that reservation can still be running.
use std::{
    fs::{self, File, OpenOptions, TryLockError},
    io::ErrorKind,
    os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt},
    path::PathBuf,
    sync::OnceLock,
};

use crate::{Error, Result, Services};
use asaroton_store::Store;

fn identity(file: &File) -> Result<String> {
    // All participating processes on Linux see the same kernel boot ID. With no boot
    // identity, keep the claim local to this process and require offline reconciliation.
    static BOOT: OnceLock<String> = OnceLock::new();
    let boot = BOOT.get_or_init(|| {
        fs::read_to_string("/proc/sys/kernel/random/boot_id")
            .ok()
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| format!("process-{:032x}", rand::random::<u128>()))
    });
    let meta = file.metadata().map_err(Error::AdminTaskLock)?;
    Ok(format!("{boot}:{:x}:{:x}", meta.dev(), meta.ino()))
}

/// Created before the SQL claim, moved into the submitted worker and held through its final write.
/// If that write fails or the worker dies, its file stays available for recovery.
#[derive(Debug)]
pub struct AdminTask {
    pub id: String,
    owner: String,
    path: PathBuf,
    _lock: File,
}

impl AdminTask {
    /// Notes how far the work is, for who asks. Work does not end because this cannot be written.
    pub async fn note(&self, store: &dyn Store, outcome: &str) {
        if let Err(e) = store.note_admin_task(&self.id, &self.owner, outcome).await {
            tracing::warn!(task_id=%self.id, error=%e, "could not note how far an operator task is");
        }
    }

    pub async fn finish(
        &self,
        store: &dyn Store,
        status: &str,
        outcome: Option<&str>,
        failure: Option<&str>,
    ) -> Result<()> {
        if !store
            .finish_admin_task(&self.id, &self.owner, status, outcome, failure)
            .await?
        {
            return Err(Error::internal(
                "The task reservation no longer belongs to this worker.",
            ));
        }
        self.remove_file();
        Ok(())
    }

    fn remove_file(&self) {
        if let Err(e) = fs::remove_file(&self.path)
            && e.kind() != ErrorKind::NotFound
        {
            tracing::warn!(task_id=%self.id, error=%e, "could not remove finished operator task lock");
        }
    }
}

impl Services {
    fn task_dir(&self) -> Result<PathBuf> {
        let data = self
            .config
            .media_dir
            .parent()
            .ok_or_else(|| Error::internal("The media directory has no parent."))?;
        let path = data.join("operator-task-locks");
        fs::DirBuilder::new()
            .mode(0o700)
            .recursive(true)
            .create(&path)
            .map_err(Error::AdminTaskLock)?;
        Ok(path)
    }

    pub async fn claim_admin_task(
        &self,
        resource: &str,
        action: &str,
    ) -> Result<Option<AdminTask>> {
        let id = format!("{:032x}", rand::random::<u128>());
        let path = self.task_dir()?.join(&id);
        let lock = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&path)
            .map_err(Error::AdminTaskLock)?;
        lock.lock().map_err(Error::AdminTaskLock)?;
        let task = AdminTask {
            owner: identity(&lock)?,
            id,
            path,
            _lock: lock,
        };
        if !self
            .store
            .claim_admin_task(&task.id, resource, action, &task.owner)
            .await?
        {
            task.remove_file();
            return Ok(None);
        }
        Ok(Some(task))
    }

    /// The kernel releases an interrupted worker's lock. A copied file or a different boot
    /// does not prove death, and never authorizes clearing the database reservation.
    pub async fn recover_admin_tasks(&self) -> Result<()> {
        let rows = self.store.owned_active_tasks().await?;
        if rows.is_empty() {
            return Ok(());
        }
        let dir = self.task_dir()?;
        for (id, owner) in rows {
            if id.len() != 32 || !id.bytes().all(|v| v.is_ascii_hexdigit()) {
                continue;
            }
            let path = dir.join(&id);
            let lock = match File::open(&path) {
                Ok(file) => file,
                Err(e) if e.kind() == ErrorKind::NotFound => continue,
                Err(e) => return Err(Error::AdminTaskLock(e)),
            };
            if identity(&lock)? != owner {
                continue;
            }
            match lock.try_lock() {
                Ok(()) => (),
                Err(TryLockError::WouldBlock) => continue,
                Err(TryLockError::Error(e)) => return Err(Error::AdminTaskLock(e)),
            }
            // The status could have become final between reading the list and taking the lock.
            if self.store.finish_admin_task(&id, &owner, "failed", None,
                Some("The original worker stopped. Earlier changes may already have taken effect.")).await? {
                tracing::warn!(task_id=%id, "recovered interrupted operator task");
            }
            if let Err(e) = fs::remove_file(&path)
                && e.kind() != ErrorKind::NotFound
            {
                tracing::warn!(task_id=%id, error=%e, "could not remove interrupted operator task lock");
            }
        }
        Ok(())
    }
}

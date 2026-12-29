//! That a database is used by one server only: the one whose accounts are in it.
//!
//! With another `server_name` this server would be another one. The accounts and the uploads in the
//! database would be those of a server elsewhere, and copies of files from elsewhere are removed
//! when they take more than they may.
use async_trait::async_trait;
use ruma::ServerName;

use crate::{Error, Result, Store};

/// Refuses a database that belongs to a server of another name. The name is noted in the database
/// at the first start, and has to be the same at every start after it.
///
/// Two things keep a server with the right name from being refused. Without accounts any name will
/// do, whatever was noted: a mistake in the name at the very first start can be corrected. And in
/// a database of before the note, one account of this server is enough.
pub async fn claim_database(store: &dyn Store, name: &ServerName) -> Result<()> {
    check_owner(store, name).await?;
    if store.noted_server_name().await?.as_deref() == Some(name.as_str()) {
        return Ok(());
    }
    store.note_server_name(name).await
}

/// Like [`claim_database`], but notes nothing.
pub async fn check_owner(store: &dyn Store, name: &ServerName) -> Result<()> {
    let noted = store.noted_server_name().await?;
    if noted.as_deref() == Some(name.as_str()) {
        return Ok(());
    }
    let of_accounts = store.server_of_accounts(name).await?;
    match of_accounts.map(|server| noted.unwrap_or(server)) {
        Some(owner) if owner != name.as_str() => Err(Error::Refused(format!(
            "the configuration has server_name = \"{name}\", but this database belongs to the \
             server \"{owner}\", and a server cannot change its name; set server_name to \
             \"{owner}\" (exactly so, also the capitals), or give the other server a database_url \
             and a data_dir of its own"
        ))),
        _ => Ok(()),
    }
}

#[async_trait]
pub trait ServerNameStore: Send + Sync {
    /// The name that [`Self::note_server_name`] noted last.
    async fn noted_server_name(&self) -> Result<Option<String>>;
    async fn note_server_name(&self, name: &ServerName) -> Result<()>;
    /// `name` when there is an account of that server, otherwise the server of one that is there.
    /// `None` when there are no accounts.
    async fn server_of_accounts(&self, name: &ServerName) -> Result<Option<String>>;

    /// Notes that what is in the database comes from an import, and of what `copy`, or that the
    /// import is not finished.
    async fn note_import(&self, copy: &str) -> Result<()>;
    /// What [`Self::note_import`] noted, if nothing but an import has written to the database.
    async fn only_imported(&self) -> Result<Option<String>>;
    /// A server begins to use the database. From now on it has more than what was imported.
    async fn put_to_use(&self) -> Result<()>;
}

/// `$server` is what follows the localpart in the ID of a user, and what is around it makes it text.
macro_rules! server_name_store {
    ($store:ident,$driver:ident,$reader:ident,$writer:ident,$upsert:literal,$server:literal,
     ($read:literal,$as_text:literal)) => {
        #[cfg_attr(feature = "mysql", asaroton_store_macros::retry_deadlocks)]
        #[async_trait::async_trait]
        impl crate::ServerNameStore for $store {
            async fn noted_server_name(&self) -> crate::Result<Option<String>> {
                Ok(
                    sqlx::query_scalar(
                        "SELECT value FROM server_settings WHERE name='server_name'",
                    )
                    .fetch_optional(&self.$reader)
                    .await?,
                )
            }

            async fn note_server_name(&self, name: &ruma::ServerName) -> crate::Result<()> {
                let mut q = sqlx::QueryBuilder::<sqlx::$driver>::new(
                    "INSERT INTO server_settings (name,value) VALUES ('server_name',",
                );
                q.push_bind(name.as_str()).push(concat!(")", $upsert));
                q.build().execute(&self.$writer).await?;
                Ok(())
            }

            async fn server_of_accounts(
                &self,
                name: &ruma::ServerName,
            ) -> crate::Result<Option<String>> {
                let mut q = sqlx::QueryBuilder::<sqlx::$driver>::new(concat!(
                    "SELECT ",
                    $read,
                    $server,
                    $as_text,
                    " FROM users ORDER BY CASE WHEN ",
                    $server,
                    "="
                ));
                q.push_bind(name.as_str())
                    .push(" THEN 0 ELSE 1 END LIMIT 1");
                Ok(q.build_query_scalar().fetch_optional(&self.$reader).await?)
            }

            async fn note_import(&self, copy: &str) -> crate::Result<()> {
                let mut q = sqlx::QueryBuilder::<sqlx::$driver>::new(
                    "INSERT INTO server_settings (name,value) VALUES ('only_imported',",
                );
                q.push_bind(copy).push(concat!(")", $upsert));
                q.build().execute(&self.$writer).await?;
                Ok(())
            }

            async fn only_imported(&self) -> crate::Result<Option<String>> {
                Ok(sqlx::query_scalar(
                    "SELECT value FROM server_settings WHERE name='only_imported'",
                )
                .fetch_optional(&self.$reader)
                .await?)
            }

            async fn put_to_use(&self) -> crate::Result<()> {
                sqlx::query("DELETE FROM server_settings WHERE name='only_imported'")
                    .execute(&self.$writer)
                    .await?;
                Ok(())
            }
        }
    };
}
pub(crate) use server_name_store;

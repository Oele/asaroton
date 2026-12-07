//! A delivery owns one physical connection across the bounded mail send.
use std::fmt;

use sqlx::{MySql, MySqlConnection, pool::PoolConnection};

use super::MySqlStore;
use crate::{Error, Result, ThreepidSession};

pub(crate) struct Delivery {
    connection: PoolConnection<MySql>,
    lock_name: String,
}

impl fmt::Debug for Delivery {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Delivery").finish_non_exhaustive()
    }
}

impl Delivery {
    pub(super) async fn reserve(
        store: &MySqlStore,
        session: &ThreepidSession,
    ) -> Result<Option<Self>> {
        let mut connection = store.pool.acquire().await?;
        // GET_LOCK is scoped to the connection, outside InnoDB. If a task is
        // cancelled at any await (including COMMIT), discard the connection
        // rather than lending an open transaction or a held lock to the pool.
        connection.close_on_drop();
        let lock_name: String = sqlx::query_scalar(
            "SELECT SHA2(CONCAT('asaroton:threepid:',
                     SHA2(IF(@@lower_case_table_names=0,DATABASE(),LOWER(DATABASE())),256),
                     SHA2(?,256),SHA2(?,256),SHA2(?,256),SHA2(?,256)),256)",
        )
        .bind(session.client_secret.as_bytes())
        .bind(session.medium.as_bytes())
        .bind(session.address.as_bytes())
        .bind(session.purpose.as_str().as_bytes())
        .fetch_one(&mut *connection)
        .await?;
        let acquired: Option<i64> = sqlx::query_scalar("SELECT GET_LOCK(?,0)")
            .bind(&lock_name)
            .fetch_one(&mut *connection)
            .await?;
        match acquired {
            Some(0) => Ok(None),
            Some(1) => {
                sqlx::raw_sql("START TRANSACTION")
                    .execute(&mut *connection)
                    .await?;
                Ok(Some(Self {
                    connection,
                    lock_name,
                }))
            }
            _ => Err(Error::Interrupted("could not reserve 3PID delivery".into())),
        }
    }

    pub(super) fn connection(&mut self) -> &mut MySqlConnection {
        &mut self.connection
    }

    async fn finish(mut self, action: &'static str) -> Result<()> {
        sqlx::raw_sql(action).execute(&mut *self.connection).await?;
        let released: Option<i64> = sqlx::query_scalar("SELECT RELEASE_LOCK(?)")
            .bind(&self.lock_name)
            .fetch_one(&mut *self.connection)
            .await?;
        if released != Some(1) {
            return Err(Error::Interrupted(
                "3PID delivery reservation was lost".into(),
            ));
        }
        Ok(())
    }

    pub(crate) async fn commit(self) -> Result<()> {
        self.finish("COMMIT").await
    }

    pub(crate) async fn rollback(self) -> Result<()> {
        self.finish("ROLLBACK").await
    }
}

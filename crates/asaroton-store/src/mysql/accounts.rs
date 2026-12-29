//! Local accounts and versioned password credentials.

use ruma::{OwnedUserId, UserId};
use sqlx::{MySql, Transaction};

use super::MySqlStore;
use crate::{
    Error, NewUser, Result, User,
    account_rows::{UserRow, avatar_sql, name_sql, same_but_for_case},
    now_ts,
};

#[cfg(test)]
mod tests;

pub(super) const USER_COLUMNS: &str = concat!(
    "CONVERT(user_id USING utf8mb4) AS user_id, ",
    name_sql!("display_name"),
    " AS display_name, ",
    avatar_sql!("avatar_url"),
    " AS avatar_url,
     is_admin, is_guest, is_deactivated, is_locked, is_suspended,
     appservice_id, created_ts, credential_version, profile_fields"
);

fn read_user_sql() -> sqlx::AssertSqlSafe<String> {
    sqlx::AssertSqlSafe(format!(
        "SELECT {USER_COLUMNS} FROM users WHERE user_hash=UNHEX(SHA2(?,256)) AND user_id=?"
    ))
}

/// The same for an account that the transaction has just written. The lock, which it has already,
/// is for what the rest of the transaction reads: a plain read here would keep that as old as this.
fn read_written_user_sql() -> sqlx::AssertSqlSafe<String> {
    sqlx::AssertSqlSafe(format!("{} FOR UPDATE", read_user_sql().0))
}

pub(super) async fn insert_user_with_pk(
    tx: &mut Transaction<'_, MySql>,
    user: NewUser,
) -> Result<(i64, User)> {
    let identity = user.user_id.as_str().as_bytes();
    let result = sqlx::query(
        "INSERT INTO users (user_id,password_hash,display_name,is_admin,is_guest,appservice_id,created_ts)
         VALUES (?,?,?,?,?,?,?)",
    )
    .bind(identity)
    .bind(user.password_hash)
    .bind(user.display_name)
    .bind(user.is_admin)
    .bind(user.is_guest)
    .bind(user.appservice_id)
    .bind(now_ts())
    .execute(&mut **tx)
    .await;
    let inserted = match result {
        Ok(result) => result.last_insert_id(),
        Err(error) => {
            if error
                .as_database_error()
                .is_some_and(sqlx::error::DatabaseError::is_unique_violation)
            {
                let exact: Option<bool> = sqlx::query_scalar(
                    "SELECT user_id=? FROM users WHERE user_hash=UNHEX(SHA2(?,256)) FOR SHARE",
                )
                .bind(identity)
                .bind(identity)
                .fetch_optional(&mut **tx)
                .await?;
                match exact {
                    Some(true) => return Err(Error::AlreadyExists("user")),
                    Some(false) => {
                        return Err(Error::Refused("user identity digest collision".into()));
                    }
                    None => (),
                }
            }
            return Err(error.into());
        }
    };
    let pk = i64::try_from(inserted)
        .map_err(|_| Error::Corrupt("user primary key out of range".into()))?;
    let row = sqlx::query_as::<_, UserRow>(read_written_user_sql())
        .bind(identity)
        .bind(identity)
        .fetch_one(&mut **tx)
        .await?;
    Ok((pk, row.try_into()?))
}

/// Make a guest who may log in an ordinary member with this password.
pub(super) async fn upgrade_guest(
    tx: &mut Transaction<'_, MySql>,
    user: &UserId,
    password_hash: &str,
) -> Result<(i64, User)> {
    let identity = user.as_str().as_bytes();
    let pk = lock_account_id(tx, user)
        .await?
        .ok_or(Error::AlreadyExists("user"))?;
    let upgraded = sqlx::query(
        "UPDATE users SET is_guest=FALSE,password_hash=?,credential_version=credential_version+1
         WHERE id=? AND is_guest AND NOT is_deactivated AND NOT is_locked",
    )
    .bind(password_hash)
    .bind(pk)
    .execute(&mut **tx)
    .await?;
    if upgraded.rows_affected() == 0 {
        return Err(Error::AlreadyExists("user"));
    }
    let row = sqlx::query_as::<_, UserRow>(read_written_user_sql())
        .bind(identity)
        .bind(identity)
        .fetch_one(&mut **tx)
        .await?;
    Ok((pk, row.try_into()?))
}

async fn insert_user(tx: &mut Transaction<'_, MySql>, user: NewUser) -> Result<User> {
    Ok(insert_user_with_pk(tx, user).await?.1)
}

/// Serialize changes to an account's devices and tokens, including revocation
/// for accounts which may no longer log in.
pub(super) async fn lock_account_id(
    tx: &mut Transaction<'_, MySql>,
    user: &UserId,
) -> Result<Option<i64>> {
    let identity = user.as_str().as_bytes();
    Ok(sqlx::query_scalar(
        "SELECT id FROM users WHERE user_hash=UNHEX(SHA2(?,256)) AND user_id=? FOR UPDATE",
    )
    .bind(identity)
    .bind(identity)
    .fetch_optional(&mut **tx)
    .await?)
}

#[derive(sqlx::FromRow)]
struct LoginAccount {
    id: i64,
    is_deactivated: bool,
    is_locked: bool,
    credential_version: i64,
    has_password: bool,
}

/// Recheck the account and optional password revision under the lock held until
/// the caller commits its new device and session credentials.
pub(super) async fn lock_login_account(
    tx: &mut Transaction<'_, MySql>,
    user: &UserId,
    credential_version: Option<i64>,
) -> Result<i64> {
    let identity = user.as_str().as_bytes();
    let row = sqlx::query_as::<_, LoginAccount>(
        "SELECT id,is_deactivated,is_locked,credential_version,password_hash IS NOT NULL AS has_password
         FROM users WHERE user_hash=UNHEX(SHA2(?,256)) AND user_id=? FOR UPDATE",
    ).bind(identity).bind(identity).fetch_optional(&mut **tx).await?;
    let account = row.ok_or(if credential_version.is_some() {
        Error::StalePasswordCredential
    } else {
        Error::AccountDeactivated
    })?;
    if account.is_deactivated {
        return Err(Error::AccountDeactivated);
    }
    if let Some(version) = credential_version {
        if version != account.credential_version || !account.has_password {
            return Err(Error::StalePasswordCredential);
        }
        if account.is_locked {
            return Err(Error::AccountLocked);
        }
    }
    Ok(account.id)
}

pub(super) async fn set_password_hash(
    db: impl sqlx::MySqlExecutor<'_>,
    user: &UserId,
    hash: Option<&str>,
) -> Result<()> {
    let identity = user.as_str().as_bytes();
    sqlx::query(
        "UPDATE users SET password_hash=?, credential_version=credential_version+1
         WHERE user_hash=UNHEX(SHA2(?,256)) AND user_id=?",
    )
    .bind(hash)
    .bind(identity)
    .bind(identity)
    .execute(db)
    .await?;
    Ok(())
}

impl MySqlStore {
    /// Create an account with the administrator and guest flags supplied by the caller.
    pub async fn create_user(&self, user: NewUser) -> Result<User> {
        let mut tx = self.pool.begin().await?;
        let created = insert_user(&mut tx, user).await?;
        tx.commit().await?;
        Ok(created)
    }

    /// Return the account and its profile for this exact Matrix ID.
    pub async fn get_user(&self, user: &UserId) -> Result<Option<User>> {
        let identity = user.as_str().as_bytes();
        sqlx::query_as::<_, UserRow>(read_user_sql())
            .bind(identity)
            .bind(identity)
            .fetch_optional(&self.pool)
            .await?
            .map(User::try_from)
            .transpose()
    }

    /// Check whether an account is present, including guests and deactivated users.
    pub async fn user_exists(&self, user: &UserId) -> Result<bool> {
        let identity = user.as_str().as_bytes();
        Ok(sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM users WHERE user_hash=UNHEX(SHA2(?,256)) AND user_id=?)",
        )
        .bind(identity)
        .bind(identity)
        .fetch_one(&self.pool)
        .await?)
    }

    /// The accounts with this name in whatever case.
    pub async fn users_in_any_case(&self, user: &UserId) -> Result<Vec<OwnedUserId>> {
        let found: Vec<String> = sqlx::query_scalar(
            "SELECT CONVERT(user_id USING utf8mb4) FROM users
             WHERE any_case_hash=UNHEX(SHA2(LOWER(CONVERT(? USING utf8mb4)),256)) ORDER BY id",
        )
        .bind(user.as_str().as_bytes())
        .fetch_all(&self.pool)
        .await?;
        same_but_for_case(found, user)
    }

    /// Count local users other than guests and application-service accounts.
    pub async fn count_users(&self) -> Result<i64> {
        Ok(sqlx::query_scalar(
            "SELECT COUNT(*) FROM users WHERE NOT is_guest AND appservice_id IS NULL",
        )
        .fetch_one(&self.pool)
        .await?)
    }

    /// Read the stored password hash and its checked revision together.
    pub async fn get_password_credential(&self, user: &UserId) -> Result<Option<(String, i64)>> {
        let identity = user.as_str().as_bytes();
        Ok(sqlx::query_as(
            "SELECT password_hash,credential_version FROM users
             WHERE user_hash=UNHEX(SHA2(?,256)) AND user_id=? AND password_hash IS NOT NULL",
        )
        .bind(identity)
        .bind(identity)
        .fetch_optional(&self.pool)
        .await?)
    }

    /// Read the current stored password hash.
    pub async fn get_password_hash(&self, user: &UserId) -> Result<Option<String>> {
        Ok(self
            .get_password_credential(user)
            .await?
            .map(|(hash, _)| hash))
    }

    /// Replace or remove the hash and invalidate earlier password checks.
    pub async fn set_password_hash(&self, user: &UserId, hash: Option<&str>) -> Result<()> {
        set_password_hash(&self.pool, user, hash).await
    }

    /// Replace the hash representation only if both its previous bytes and its
    /// checked revision still match. This preserves existing password checks.
    pub async fn upgrade_password_hash(
        &self,
        user: &UserId,
        old: &str,
        new: &str,
        version: i64,
    ) -> Result<()> {
        let identity = user.as_str().as_bytes();
        sqlx::query(
            "UPDATE users SET password_hash=? WHERE user_hash=UNHEX(SHA2(?,256)) AND user_id=?
             AND CAST(password_hash AS BINARY)=? AND credential_version=? AND NOT is_deactivated",
        )
        .bind(new)
        .bind(identity)
        .bind(identity)
        .bind(old.as_bytes())
        .bind(version)
        .execute(&self.pool)
        .await?;
        Ok(())
    }
}

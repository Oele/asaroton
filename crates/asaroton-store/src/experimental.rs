//! Per-account admin feature switches, separate from user-writable account data.
use async_trait::async_trait;
use ruma::UserId;

#[async_trait]
pub trait ExperimentalStore: Send + Sync {
    async fn push_feature_enabled(&self, user: &UserId) -> crate::Result<bool>;
    async fn set_push_feature(&self, user: &UserId, enabled: bool) -> crate::Result<()>;
}

macro_rules! experimental_store {
    ($store:ident,$driver:ident,$reader:ident,$writer:ident,$upsert:literal) => {
        #[cfg_attr(feature = "mysql", asaroton_store_macros::retry_deadlocks)]
        #[async_trait::async_trait]
        impl crate::ExperimentalStore for $store {
            async fn push_feature_enabled(&self, user: &ruma::UserId) -> crate::Result<bool> {
                let mut q = sqlx::QueryBuilder::<sqlx::$driver>::new(
                    "SELECT msc3881 FROM admin_experimental_flags WHERE user_id=",
                );
                q.push_bind(user.as_str());
                Ok(q.build_query_scalar()
                    .fetch_optional(&self.$reader)
                    .await?
                    .unwrap_or(false))
            }
            async fn set_push_feature(
                &self,
                user: &ruma::UserId,
                enabled: bool,
            ) -> crate::Result<()> {
                let mut q = sqlx::QueryBuilder::<sqlx::$driver>::new(
                    "INSERT INTO admin_experimental_flags(user_id,msc3881) VALUES(",
                );
                q.push_bind(user.as_str())
                    .push(",")
                    .push_bind(enabled)
                    .push(")")
                    .push($upsert);
                q.build().execute(&self.$writer).await?;
                Ok(())
            }
        }
    };
}
pub(crate) use experimental_store;

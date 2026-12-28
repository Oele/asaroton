//! Operator-requested maintenance. The database checkpoint advances with each completed batch.
use std::{sync::Arc, time::Duration};

use crate::{Services, keep_going::keep_going};

pub fn start_worker(services: Arc<Services>) {
    keep_going(
        "maintenance of the database",
        services,
        |services| async move {
            loop {
                let worked = async {
                    if services.store.background_step().await?
                        || services.store.forget_redacted_step().await?
                        || services.store.event_media_step().await?
                        || (services.store)
                            .event_resign_step(&services.config.server_name, &services.signing_key)
                            .await?
                    {
                        return Ok(true);
                    }
                    services.store.search_forget_step().await
                }
                .await;
                let pause = match worked {
                    Ok(true) => Duration::from_millis(30),
                    Ok(false) => Duration::from_secs(30),
                    Err(error) => {
                        tracing::warn!(%error, "background maintenance will retry");
                        Duration::from_secs(5)
                    }
                };
                tokio::select! {
                    () = services.background_wake.notified() => {}
                    () = tokio::time::sleep(pause) => {}
                }
            }
        },
    );
}

//! Periodic cleanup. Safe to run on every node.
use crate::AppState;
use object_store::{ObjectStoreExt, path::Path};
use relay_db::{attachments, users};
use std::time::Duration;

const BATCH: i64 = 200;

pub async fn sweep(state: &AppState) -> anyhow::Result<()> {
    users::purge_expired_refresh(&state.db).await?;
    attachments::purge_unbound(&state.db).await?;
    // Drain the whole backlog, stopping early if storage keeps failing.
    loop {
        let batch = attachments::pending_deletions(&state.db, BATCH).await?;
        let mut removed = 0;
        for key in &batch {
            match state.store.delete(&Path::parse(key)?).await {
                Ok(()) | Err(object_store::Error::NotFound { .. }) => {
                    attachments::deletion_done(&state.db, key).await?;
                    removed += 1;
                }
                Err(error) => tracing::warn!(%error, %key, "file deletion will be retried"),
            }
        }
        if batch.len() < BATCH as usize || removed == 0 {
            return Ok(());
        }
    }
}

pub async fn run(state: AppState) {
    let mut tick = tokio::time::interval(Duration::from_secs(60));
    loop {
        tick.tick().await;
        if let Err(error) = sweep(&state).await {
            tracing::warn!(?error, "cleanup failed");
        }
    }
}

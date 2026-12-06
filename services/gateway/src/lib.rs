//! Real-time gateway: one task per connection, events fanned out from Redis.
mod hub;
mod session;

use anyhow::{Context, Result};
use relay_auth::Keys;
use relay_common::config::GatewayConfig;
use relay_db::{Pool, cache::Cache, presence};
use std::{collections::HashMap, net::IpAddr, sync::{Arc, Mutex}, time::Duration};
use tokio::{net::TcpListener, sync::Semaphore};
use tokio_util::{sync::CancellationToken, task::TaskTracker};

pub struct Gateway {
    db: Pool,
    cache: Cache,
    keys: Keys,
    hub: Arc<hub::Hub>,
    config: GatewayConfig,
    pending: Mutex<HashMap<IpAddr, usize>>,
    /// Limits concurrent `READY` builds so event delivery keeps database capacity.
    building: Semaphore,
    shutdown: CancellationToken,
}

impl Gateway {
    pub async fn connect(config: GatewayConfig, shutdown: CancellationToken) -> Result<Arc<Self>> {
        let db = relay_db::connect(&config.database_url, config.db_max_connections)
            .await
            .context("connecting to PostgreSQL")?;
        let cache = Cache::connect(&config.redis_url).await.context("connecting to Redis")?;
        let keys = Keys::verifier(&std::fs::read(&config.jwt_public_key_path).context("reading JWT public key")?)?;
        let subscriber = Cache::subscriber(&config.redis_url).await.context("subscribing to Redis")?;
        let hub = hub::Hub::start(db.clone(), subscriber, shutdown.clone());
        let building = Semaphore::new((config.db_max_connections as usize / 2).max(1));
        Ok(Arc::new(Self { db, cache, keys, hub, config, pending: Mutex::default(), building, shutdown }))
    }

    /// Accepts until `shutdown` fires, then closes every connection and waits for cleanup.
    pub async fn serve(self: Arc<Self>, listener: TcpListener) -> Result<()> {
        let slots = Arc::new(Semaphore::new(self.config.max_connections));
        let tasks = TaskTracker::new();
        tasks.spawn(self.clone().reap_presence());
        loop {
            let accepted = tokio::select! {
                () = self.shutdown.cancelled() => break,
                a = listener.accept() => a,
            };
            let (stream, peer) = match accepted {
                Ok(a) => a,
                Err(error) => {
                    // Typically file-descriptor exhaustion: back off instead of spinning.
                    tracing::warn!(%error, "accept failed");
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    continue;
                }
            };
            // At capacity the socket is dropped at once.
            let Ok(slot) = slots.clone().try_acquire_owned() else { continue };
            let gateway = self.clone();
            tasks.spawn(async move {
                let _slot = slot;
                session::run(gateway, stream, peer.ip()).await;
            });
        }
        tasks.close();
        if tokio::time::timeout(Duration::from_secs(15), tasks.wait()).await.is_err() {
            tracing::warn!("some connections did not close in time");
        }
        Ok(())
    }

    /// Announces users left behind by a node that died without cleaning up.
    async fn reap_presence(self: Arc<Self>) {
        let mut tick = tokio::time::interval(Duration::from_millis(self.config.heartbeat_ms.min(10_000)));
        loop {
            tokio::select! {
                () = self.shutdown.cancelled() => return,
                _ = tick.tick() => {}
            }
            if let Err(error) = self.sweep_presence().await {
                tracing::warn!(%error, "presence sweep failed");
            }
        }
    }

    async fn sweep_presence(&self) -> Result<(), presence::Error> {
        let mut failed = Vec::new();
        loop {
            let users = self.cache.presence_reap().await?;
            if users.is_empty() {
                break;
            }
            for user in users {
                if let Err(error) = self.announce_departure(user).await {
                    tracing::warn!(%error, "presence not announced");
                    failed.push(user);
                }
            }
        }
        // Put back only after draining, so a failing announcement waits for the next tick.
        for user in failed {
            self.cache.presence_requeue(user).await?;
        }
        Ok(())
    }

    /// Invisible users already look offline, so their comings and goings stay silent.
    async fn announce_departure(&self, user: i64) -> Result<(), presence::Error> {
        if !presence::is_invisible(&self.db, user).await? {
            presence::announce(&self.db, &self.cache, user).await?;
        }
        Ok(())
    }
}

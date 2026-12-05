use crate::uploads::UploadSlots;
use anyhow::{Context, Result};
use object_store::{ObjectStore, path::Path};
use relay_auth::{Keys, Passwords};
use relay_common::{config::ApiConfig, snowflake::Snowflake};
use relay_db::{Pool, cache::Cache};
use std::sync::Arc;

#[derive(Clone)]
pub struct AppState(Arc<Inner>);

pub struct Inner {
    pub db: Pool,
    pub cache: Cache,
    pub keys: Keys,
    pub passwords: Passwords,
    pub ids: Snowflake,
    pub store: Box<dyn ObjectStore>,
    pub store_prefix: Path,
    pub uploads: UploadSlots,
    pub config: ApiConfig,
}

impl std::ops::Deref for AppState {
    type Target = Inner;
    fn deref(&self) -> &Inner {
        &self.0
    }
}

fn open_store(url: &str) -> Result<(Box<dyn ObjectStore>, Path)> {
    // `file://./relative` is a convenience for development.
    if let Some(dir) = url.strip_prefix("file://") {
        std::fs::create_dir_all(dir)?;
        let fs = object_store::local::LocalFileSystem::new_with_prefix(dir)?;
        return Ok((Box::new(fs), Path::default()));
    }
    let url = url::Url::parse(url).context("STORAGE_URL")?;
    // S3 credentials and region come from the usual AWS_* variables.
    let env = std::env::vars().filter_map(|(k, v)| k.starts_with("AWS_").then(|| (k.to_ascii_lowercase(), v)));
    Ok(object_store::parse_url_opts(&url, env)?)
}

impl AppState {
    pub async fn connect(config: ApiConfig) -> Result<Self> {
        let db = relay_db::connect(&config.database_url, config.db_max_connections)
            .await
            .context("connecting to PostgreSQL")?;
        let cache = Cache::connect(&config.redis_url).await.context("connecting to Redis")?;
        let keys = Keys::from_ed_pem(
            &std::fs::read(&config.jwt_private_key_path).context("reading JWT private key")?,
            &std::fs::read(&config.jwt_public_key_path).context("reading JWT public key")?,
        )?;
        let (store, store_prefix) = open_store(&config.storage_url)?;
        Ok(Self(Arc::new(Inner {
            db,
            cache,
            keys,
            passwords: Passwords::new(4)?,
            ids: Snowflake::new(config.node_id),
            store,
            store_prefix,
            uploads: UploadSlots::default(),
            config,
        })))
    }
}

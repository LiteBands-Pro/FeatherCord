use anyhow::{Context, Result};
use secrecy::SecretString;
use std::{net::SocketAddr, str::FromStr};

pub struct ApiConfig {
    pub database_url: SecretString,
    pub redis_url: SecretString,
    pub bind: SocketAddr,
    pub node_id: u16,
    pub db_max_connections: u32,
    pub jwt_private_key_path: String,
    pub jwt_public_key_path: String,
    pub storage_url: String,
    pub max_upload_bytes: u64,
    /// Total stored attachment bytes allowed per uploader.
    pub user_storage_bytes: u64,
    pub cookie_secure: bool,
    /// Take the client address from `X-Forwarded-For`. Only behind a trusted proxy.
    pub trust_proxy: bool,
}

fn required(key: &str) -> Result<String> {
    std::env::var(key).with_context(|| format!("{key} is not set"))
}

fn or<T: FromStr>(key: &str, default: T) -> Result<T>
where
    T::Err: std::error::Error + Send + Sync + 'static,
{
    match std::env::var(key) {
        Ok(v) => v.parse().with_context(|| format!("{key} is invalid")),
        Err(_) => Ok(default),
    }
}

/// No default: two processes sharing a node id would mint colliding ids.
fn node_id() -> Result<u16> {
    let n: u16 = required("NODE_ID")?.parse().context("NODE_ID is invalid")?;
    anyhow::ensure!(n < 1024, "NODE_ID must be below 1024");
    Ok(n)
}

impl ApiConfig {
    pub fn from_env() -> Result<Self> {
        dotenvy::dotenv().ok();
        Ok(Self {
            database_url: required("DATABASE_URL")?.into(),
            redis_url: required("REDIS_URL")?.into(),
            bind: or("API_BIND", SocketAddr::from(([127, 0, 0, 1], 3000)))?,
            node_id: node_id()?,
            db_max_connections: or("DB_MAX_CONNECTIONS", 10)?,
            jwt_private_key_path: required("JWT_PRIVATE_KEY_PATH")?,
            jwt_public_key_path: required("JWT_PUBLIC_KEY_PATH")?,
            storage_url: required("STORAGE_URL")?,
            max_upload_bytes: or("MAX_UPLOAD_BYTES", 25 * 1024 * 1024)?,
            user_storage_bytes: or("USER_STORAGE_BYTES", 1024 * 1024 * 1024)?,
            cookie_secure: or("COOKIE_SECURE", true)?,
            trust_proxy: or("TRUST_PROXY", false)?,
        })
    }
}

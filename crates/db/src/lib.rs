//! PostgreSQL repositories (compile-time checked) and Redis access.
pub mod access;
pub mod attachments;
pub mod cache;
pub mod channels;
pub mod events;
pub mod guilds;
pub mod messages;
pub mod presence;
pub mod social;
pub mod users;

use secrecy::{ExposeSecret, SecretString};
use sqlx::postgres::{PgPool, PgPoolOptions};
use std::time::Duration;

pub use sqlx::PgPool as Pool;

/// Migrations embedded into the binary.
pub static MIGRATOR: sqlx::migrate::Migrator = sqlx::migrate!("../../migrations");

pub async fn connect(url: &SecretString, max_connections: u32) -> Result<PgPool, sqlx::Error> {
    PgPoolOptions::new()
        .max_connections(max_connections)
        .acquire_timeout(Duration::from_secs(5))
        .connect(url.expose_secret())
        .await
}

//! HTTP-flavoured wrappers around the shared rules in `relay_db::access`.
use crate::{AppState, error::{ApiError, ApiResult}};
use relay_db::{access, guilds::{self, Standing}};
use relay_protocol::Permissions;
use sqlx::PgConnection;

pub use access::{ChannelAccess, resolve};

pub fn require(have: Permissions, need: Permissions) -> ApiResult<()> {
    if have.contains(need) { Ok(()) } else { Err(ApiError::Forbidden("missing permission")) }
}

pub trait Require {
    fn require(&self, need: Permissions) -> ApiResult<()>;
}

impl Require for ChannelAccess {
    fn require(&self, need: Permissions) -> ApiResult<()> {
        require(self.permissions, need)
    }
}

/// Non-members get `NotFound`, so server ids cannot be probed.
pub async fn member(db: &mut PgConnection, server: i64, user: i64) -> ApiResult<Standing> {
    guilds::standing(db, server, user).await?.ok_or(ApiError::NotFound)
}

pub async fn channel_on(db: &mut PgConnection, user: i64, id: i64) -> ApiResult<ChannelAccess> {
    access::channel(db, user, id).await?.ok_or(ApiError::NotFound)
}

pub async fn channel(state: &AppState, user: i64, id: i64) -> ApiResult<ChannelAccess> {
    let mut conn = state.db.acquire().await?;
    channel_on(&mut conn, user, id).await
}

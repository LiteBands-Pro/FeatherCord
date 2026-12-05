//! The single place where "may this user do that here?" is answered.
use crate::{AppState, error::{ApiError, ApiResult}};
use relay_db::{channels::{self, OverwriteRow}, guilds::{self, Standing}, social};
use relay_protocol::{Permissions, dto::{self, channel_kind}, permissions::channel_permissions};
use sqlx::PgConnection;

pub fn require(have: Permissions, need: Permissions) -> ApiResult<()> {
    if have.contains(need) { Ok(()) } else { Err(ApiError::Forbidden("missing permission")) }
}

/// Non-members get `NotFound`, so server ids cannot be probed.
pub async fn member(db: &mut PgConnection, server: i64, user: i64) -> ApiResult<Standing> {
    guilds::standing(db, server, user).await?.ok_or(ApiError::NotFound)
}

pub fn resolve<'a>(
    s: &Standing,
    server: i64,
    user: i64,
    rows: impl IntoIterator<Item = &'a OverwriteRow>,
) -> Permissions {
    let (mut everyone, mut roles, mut own) = (None, Vec::new(), None);
    for row in rows {
        match (row.role_id, row.user_id) {
            (Some(r), _) if r == server => everyone = Some(row.overwrite),
            (Some(r), _) if s.roles.iter().any(|(id, _)| *id == r) => roles.push(row.overwrite),
            (_, Some(u)) if u == user => own = Some(row.overwrite),
            _ => {}
        }
    }
    channel_permissions(s.permissions, everyone, roles, own)
}

pub struct ChannelAccess {
    pub channel: dto::Channel,
    pub permissions: Permissions,
    /// Recipients when this is a direct message.
    pub recipients: Vec<i64>,
}

impl ChannelAccess {
    pub fn require(&self, need: Permissions) -> ApiResult<()> {
        require(self.permissions, need)
    }
}

pub async fn channel_on(db: &mut PgConnection, user: i64, id: i64) -> ApiResult<ChannelAccess> {
    let channel = channels::get(&mut *db, id).await?.ok_or(ApiError::NotFound)?;
    let (permissions, recipients) = match channel.server_id {
        Some(server) => {
            let standing = member(&mut *db, server.0, user).await?;
            let rows = channels::overwrites(&mut *db, id).await?;
            (resolve(&standing, server.0, user, &rows), Vec::new())
        }
        None => {
            let recipients = social::recipients(&mut *db, id).await?;
            if !recipients.contains(&user) {
                return Err(ApiError::NotFound);
            }
            let mut p = Permissions::DIRECT_MESSAGE;
            if channel.kind == channel_kind::DM {
                let open = match recipients.iter().find(|r| **r != user) {
                    Some(&other) => !social::blocked_between(&mut *db, user, other).await?,
                    None => false,
                };
                if !open {
                    p.remove(Permissions::BLOCKABLE);
                }
            }
            (p, recipients)
        }
    };
    if !permissions.contains(Permissions::VIEW_CHANNEL) {
        return Err(ApiError::NotFound);
    }
    Ok(ChannelAccess { channel, permissions, recipients })
}

pub async fn channel(state: &AppState, user: i64, id: i64) -> ApiResult<ChannelAccess> {
    let mut conn = state.db.acquire().await?;
    channel_on(&mut conn, user, id).await
}

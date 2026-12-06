//! The single place where "may this user do that here?" is answered, for the API and gateway alike.
use crate::{channels::{self, OverwriteRow}, guilds::{self, Standing}, social};
use relay_protocol::{Permissions, dto::{self, channel_kind}, permissions::{channel_permissions, server_permissions}};
use sqlx::{PgConnection, PgPool};
use std::collections::{HashMap, HashSet};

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

/// `None` when the channel does not exist or the user may not see it.
pub async fn channel(db: &mut PgConnection, user: i64, id: i64) -> sqlx::Result<Option<ChannelAccess>> {
    let Some(channel) = channels::get(&mut *db, id).await? else { return Ok(None) };
    let (permissions, recipients) = match channel.server_id {
        Some(server) => {
            let Some(standing) = guilds::standing(&mut *db, server.0, user).await? else { return Ok(None) };
            let rows = channels::overwrites(&mut *db, id).await?;
            (resolve(&standing, server.0, user, &rows), Vec::new())
        }
        None => {
            let recipients = social::recipients(&mut *db, id).await?;
            if !recipients.contains(&user) {
                return Ok(None);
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
        return Ok(None);
    }
    Ok(Some(ChannelAccess { channel, permissions, recipients }))
}

/// Which of `users` can see a server channel. Four queries however many users there are.
pub async fn viewers(pool: &PgPool, server: i64, channel: i64, users: &[i64]) -> sqlx::Result<HashSet<i64>> {
    let members = sqlx::query!(
        r#"SELECT m.user_id, s.owner_id = m.user_id AS "is_owner!", r.permissions AS everyone
           FROM server_members m
           JOIN servers s ON s.id = m.server_id
           JOIN roles r ON r.id = s.id
           JOIN channels c ON c.server_id = s.id AND c.id = $2
           WHERE m.server_id = $1 AND m.user_id = ANY($3)"#,
        server, channel, users
    )
    .fetch_all(pool)
    .await?;
    let mut roles: HashMap<i64, Vec<(i64, Permissions)>> = HashMap::new();
    for r in sqlx::query!(
        "SELECT mr.user_id, r.id, r.permissions FROM member_roles mr JOIN roles r ON r.id = mr.role_id
         WHERE mr.server_id = $1 AND mr.user_id = ANY($2)",
        server, users
    )
    .fetch_all(pool)
    .await?
    {
        roles.entry(r.user_id).or_default().push((r.id, Permissions::from_bits_truncate(r.permissions)));
    }
    let rows = channels::overwrites(pool, channel).await?;
    Ok(members
        .into_iter()
        .filter_map(|m| {
            let mine = roles.remove(&m.user_id).unwrap_or_default();
            let everyone = Permissions::from_bits_truncate(m.everyone);
            let permissions = server_permissions(m.is_owner, everyone, mine.iter().map(|r| r.1));
            let standing = Standing { is_owner: m.is_owner, everyone, roles: mine, permissions, rank: 0 };
            resolve(&standing, server, m.user_id, &rows)
                .contains(Permissions::VIEW_CHANNEL)
                .then_some(m.user_id)
        })
        .collect())
}

//! Who is connected lives in Redis; the chosen status lives in PostgreSQL.
use crate::{cache::Cache, events};
use relay_protocol::{Id, gateway::{ChosenStatus, Presence, Status}};
use serde_json::json;
use sqlx::PgPool;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Database(#[from] sqlx::Error),
    #[error(transparent)]
    Redis(#[from] fred::error::Error),
}

pub async fn guild_ids(pool: &PgPool, user: i64) -> sqlx::Result<Vec<i64>> {
    sqlx::query_scalar!("SELECT server_id FROM server_members WHERE user_id = $1", user)
        .fetch_all(pool)
        .await
}

async fn friend_ids(pool: &PgPool, user: i64) -> sqlx::Result<Vec<i64>> {
    sqlx::query_scalar!(
        r#"SELECT CASE WHEN user_low = $1 THEN user_high ELSE user_low END AS "id!"
           FROM friendships WHERE (user_low = $1 OR user_high = $1) AND accepted_at IS NOT NULL"#,
        user
    )
    .fetch_all(pool)
    .await
}

/// The subset of `ids` whose presence `me` may learn: yourself, friends, fellow server
/// members, and direct-message partners with no block in either direction.
pub async fn related(pool: &PgPool, me: i64, ids: &[i64]) -> sqlx::Result<Vec<i64>> {
    sqlx::query_scalar!(
        r#"SELECT x.id AS "id!" FROM (SELECT DISTINCT unnest($2::bigint[]) AS id) x
           WHERE x.id = $1
              OR EXISTS (SELECT 1 FROM server_members a JOIN server_members b USING (server_id)
                         WHERE a.user_id = $1 AND b.user_id = x.id)
              OR EXISTS (SELECT 1 FROM friendships f WHERE f.accepted_at IS NOT NULL
                         AND f.user_low = LEAST($1, x.id) AND f.user_high = GREATEST($1, x.id))
              OR (EXISTS (SELECT 1 FROM dm_recipients a JOIN dm_recipients b USING (channel_id)
                          WHERE a.user_id = $1 AND b.user_id = x.id)
                  AND NOT EXISTS (SELECT 1 FROM user_blocks k
                          WHERE (k.blocker_id = $1 AND k.blocked_id = x.id)
                             OR (k.blocker_id = x.id AND k.blocked_id = $1)))"#,
        me, ids
    )
    .fetch_all(pool)
    .await
}

pub async fn statuses(pool: &PgPool, cache: &Cache, ids: &[i64]) -> Result<Vec<Presence>, Error> {
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    let rows = sqlx::query!(
        "SELECT user_id, preferred_status FROM user_settings WHERE user_id = ANY($1)",
        ids
    )
    .fetch_all(pool)
    .await?;
    let users: Vec<i64> = rows.iter().map(|r| r.user_id).collect();
    let online = cache.connected(&users).await?;
    Ok(rows
        .iter()
        .zip(online)
        .map(|(r, on)| Presence {
            user_id: Id(r.user_id),
            status: if on { ChosenStatus::visible(r.preferred_status) } else { Status::Offline },
        })
        .collect())
}

pub async fn is_invisible(pool: &PgPool, user: i64) -> sqlx::Result<bool> {
    // A user that no longer exists is treated as invisible, so nothing is announced for it.
    let found = sqlx::query_scalar!(
        r#"SELECT preferred_status = 3 AS "i!" FROM user_settings WHERE user_id = $1"#,
        user
    )
    .fetch_optional(pool)
    .await?;
    Ok(found.unwrap_or(true))
}

pub async fn choose(pool: &PgPool, user: i64, status: ChosenStatus) -> sqlx::Result<()> {
    sqlx::query!("UPDATE user_settings SET preferred_status = $2 WHERE user_id = $1", user, status.code())
        .execute(pool)
        .await?;
    Ok(())
}

/// Tells the user's servers, friends and own sessions what they now look like.
///
/// Concurrent announcements can publish out of order, so each one looks again after
/// publishing and repeats if the truth has moved. The last word is therefore current.
pub async fn announce(pool: &PgPool, cache: &Cache, user: i64) -> Result<(), Error> {
    let Some(mut presence) = statuses(pool, cache, &[user]).await?.pop() else { return Ok(()) };
    for _ in 0..4 {
        broadcast(pool, cache, user, &presence).await?;
        match statuses(pool, cache, &[user]).await?.pop() {
            Some(now) if now.status != presence.status => presence = now,
            _ => break,
        }
    }
    Ok(())
}

async fn broadcast(pool: &PgPool, cache: &Cache, user: i64, presence: &Presence) -> Result<(), Error> {
    let data = json!(presence);
    for server in guild_ids(pool, user).await? {
        events::publish(cache, events::guild_topic(server), "PRESENCE_UPDATE", None, &data).await;
    }
    for id in friend_ids(pool, user).await?.into_iter().chain([user]) {
        events::publish(cache, events::user_topic(id), "PRESENCE_UPDATE", None, &data).await;
    }
    Ok(())
}

pub async fn is_member(pool: &PgPool, server: i64, user: i64) -> sqlx::Result<bool> {
    sqlx::query_scalar!(
        r#"SELECT EXISTS (SELECT 1 FROM server_members WHERE server_id = $1 AND user_id = $2) AS "m!""#,
        server, user
    )
    .fetch_one(pool)
    .await
}

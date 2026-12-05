//! Friends, blocks and direct-message channels.
use relay_protocol::{Id, dto};
use sqlx::{PgConnection, PgExecutor, PgPool};

fn pair(a: i64, b: i64) -> (i64, i64) {
    (a.min(b), a.max(b))
}

/// Serialises friend and block changes between two users.
async fn lock_pair(db: &mut PgConnection, a: i64, b: i64) -> sqlx::Result<()> {
    let (lo, hi) = pair(a, b);
    sqlx::query!("SELECT pg_advisory_xact_lock(hashtextextended($1::text, 0))", format!("pair:{lo}:{hi}"))
        .execute(db)
        .await?;
    Ok(())
}

/// True if either user blocked the other.
pub async fn blocked_between(db: impl PgExecutor<'_>, a: i64, b: i64) -> sqlx::Result<bool> {
    sqlx::query_scalar!(
        r#"SELECT EXISTS (SELECT 1 FROM user_blocks
           WHERE (blocker_id = $1 AND blocked_id = $2) OR (blocker_id = $2 AND blocked_id = $1)) AS "e!""#,
        a, b
    )
    .fetch_one(db)
    .await
}

pub async fn are_friends(pool: &PgPool, a: i64, b: i64) -> sqlx::Result<bool> {
    let (lo, hi) = pair(a, b);
    sqlx::query_scalar!(
        r#"SELECT EXISTS (SELECT 1 FROM friendships
           WHERE user_low = $1 AND user_high = $2 AND accepted_at IS NOT NULL) AS "e!""#,
        lo, hi
    )
    .fetch_one(pool)
    .await
}

pub async fn share_server(pool: &PgPool, a: i64, b: i64) -> sqlx::Result<bool> {
    sqlx::query_scalar!(
        r#"SELECT EXISTS (SELECT 1 FROM server_members x JOIN server_members y USING (server_id)
           WHERE x.user_id = $1 AND y.user_id = $2) AS "e!""#,
        a, b
    )
    .fetch_one(pool)
    .await
}

/// Sends a request, or accepts the one the other side sent. `None`: blocked.
pub async fn befriend(pool: &PgPool, me: i64, other: i64) -> sqlx::Result<Option<()>> {
    let (lo, hi) = pair(me, other);
    let mut tx = pool.begin().await?;
    lock_pair(&mut tx, me, other).await?;
    if blocked_between(&mut *tx, me, other).await? {
        return Ok(None);
    }
    sqlx::query!(
        "INSERT INTO friendships (user_low, user_high, requested_by) VALUES ($1, $2, $3)
         ON CONFLICT (user_low, user_high) DO UPDATE
         SET accepted_at = COALESCE(friendships.accepted_at,
             CASE WHEN friendships.requested_by <> $3 THEN now() END)",
        lo, hi, me
    )
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(Some(()))
}

pub async fn unfriend(db: impl PgExecutor<'_>, a: i64, b: i64) -> sqlx::Result<()> {
    let (lo, hi) = pair(a, b);
    sqlx::query!("DELETE FROM friendships WHERE user_low = $1 AND user_high = $2", lo, hi)
        .execute(db)
        .await?;
    Ok(())
}

pub async fn block(pool: &PgPool, me: i64, other: i64) -> sqlx::Result<()> {
    let mut tx = pool.begin().await?;
    lock_pair(&mut tx, me, other).await?;
    sqlx::query!(
        "INSERT INTO user_blocks (blocker_id, blocked_id) VALUES ($1, $2) ON CONFLICT DO NOTHING",
        me, other
    )
    .execute(&mut *tx)
    .await?;
    unfriend(&mut *tx, me, other).await?;
    tx.commit().await
}

pub async fn unblock(pool: &PgPool, me: i64, other: i64) -> sqlx::Result<()> {
    sqlx::query!("DELETE FROM user_blocks WHERE blocker_id = $1 AND blocked_id = $2", me, other)
        .execute(pool)
        .await?;
    Ok(())
}

pub async fn relationships(pool: &PgPool, me: i64) -> sqlx::Result<Vec<dto::Relationship>> {
    let rows = sqlx::query!(
        r#"SELECT u.id AS "id!", u.username AS "username!", u.display_name, r.kind AS "kind!"
           FROM (
             SELECT CASE WHEN user_low = $1 THEN user_high ELSE user_low END AS other,
                    CASE WHEN accepted_at IS NOT NULL THEN 'friend'
                         WHEN requested_by = $1 THEN 'outgoing' ELSE 'incoming' END AS kind
             FROM friendships WHERE user_low = $1 OR user_high = $1
             UNION ALL
             SELECT blocked_id, 'blocked' FROM user_blocks WHERE blocker_id = $1
           ) r JOIN users u ON u.id = r.other
           ORDER BY u.username"#,
        me
    )
    .fetch_all(pool)
    .await?;
    Ok(rows
        .into_iter()
        .map(|r| dto::Relationship {
            user: dto::User { id: Id(r.id), username: r.username, display_name: r.display_name },
            kind: r.kind,
        })
        .collect())
}

// ── Direct messages ─────────────────────────────────────────────────

pub async fn recipients(db: impl PgExecutor<'_>, channel: i64) -> sqlx::Result<Vec<i64>> {
    sqlx::query_scalar!("SELECT user_id FROM dm_recipients WHERE channel_id = $1", channel)
        .fetch_all(db)
        .await
}

async fn find_pair(db: impl PgExecutor<'_>, lo: i64, hi: i64) -> sqlx::Result<Option<i64>> {
    sqlx::query_scalar!("SELECT channel_id FROM dm_pairs WHERE user_low = $1 AND user_high = $2", lo, hi)
        .fetch_optional(db)
        .await
}

/// Returns the single 1:1 channel for the pair, creating it if needed.
pub async fn open_dm(pool: &PgPool, new_id: Id, me: i64, other: i64) -> sqlx::Result<i64> {
    let (lo, hi) = pair(me, other);
    let mut tx = pool.begin().await?;
    lock_pair(&mut tx, me, other).await?;
    if let Some(existing) = find_pair(&mut *tx, lo, hi).await? {
        sqlx::query!(
            "UPDATE dm_recipients SET closed_at = NULL WHERE channel_id = $1 AND user_id = $2",
            existing, me
        )
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        return Ok(existing);
    }
    sqlx::query!("INSERT INTO channels (id, kind) VALUES ($1, 3)", new_id.0)
        .execute(&mut *tx)
        .await?;
    sqlx::query!(
        "INSERT INTO dm_recipients (channel_id, kind, user_id) VALUES ($1, 3, $2), ($1, 3, $3)",
        new_id.0, lo, hi
    )
    .execute(&mut *tx)
    .await?;
    sqlx::query!(
        "INSERT INTO dm_pairs (user_low, user_high, channel_id) VALUES ($1, $2, $3)",
        lo, hi, new_id.0
    )
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(new_id.0)
}

pub async fn create_group(pool: &PgPool, id: Id, owner: i64, name: Option<&str>, members: &[i64]) -> sqlx::Result<()> {
    let mut tx = pool.begin().await?;
    sqlx::query!("INSERT INTO channels (id, kind, owner_id, name) VALUES ($1, 4, $2, $3)", id.0, owner, name)
        .execute(&mut *tx)
        .await?;
    sqlx::query!(
        "INSERT INTO dm_recipients (channel_id, kind, user_id) SELECT $1, 4, unnest($2::bigint[])",
        id.0, members
    )
    .execute(&mut *tx)
    .await?;
    tx.commit().await
}

/// The last person to leave removes the channel.
pub async fn leave_group(pool: &PgPool, channel: i64, user: i64) -> sqlx::Result<()> {
    let mut tx = pool.begin().await?;
    sqlx::query!("SELECT id FROM channels WHERE id = $1 FOR UPDATE", channel)
        .fetch_optional(&mut *tx)
        .await?;
    sqlx::query!("DELETE FROM dm_recipients WHERE channel_id = $1 AND user_id = $2", channel, user)
        .execute(&mut *tx)
        .await?;
    match recipients(&mut *tx, channel).await?.first() {
        None => {
            sqlx::query!("DELETE FROM channels WHERE id = $1", channel).execute(&mut *tx).await?;
        }
        Some(&next) => {
            sqlx::query!("UPDATE channels SET owner_id = $3 WHERE id = $1 AND owner_id = $2", channel, user, next)
                .execute(&mut *tx)
                .await?;
        }
    }
    tx.commit().await
}

pub async fn list_dms(pool: &PgPool, me: i64) -> sqlx::Result<Vec<dto::DmChannel>> {
    let rows = sqlx::query!(
        r#"SELECT c.id, c.kind, c.name, u.id AS user_id, u.username, u.display_name
           FROM dm_recipients mine
           JOIN channels c ON c.id = mine.channel_id
           JOIN dm_recipients r ON r.channel_id = c.id
           JOIN users u ON u.id = r.user_id
           WHERE mine.user_id = $1 AND mine.closed_at IS NULL
           ORDER BY c.id DESC, u.id"#,
        me
    )
    .fetch_all(pool)
    .await?;
    let mut out: Vec<dto::DmChannel> = Vec::new();
    for r in rows {
        if out.last().is_none_or(|c| c.id.0 != r.id) {
            out.push(dto::DmChannel { id: Id(r.id), kind: r.kind, name: r.name, recipients: Vec::new() });
        }
        if let Some(c) = out.last_mut() {
            c.recipients.push(dto::User { id: Id(r.user_id), username: r.username, display_name: r.display_name });
        }
    }
    Ok(out)
}

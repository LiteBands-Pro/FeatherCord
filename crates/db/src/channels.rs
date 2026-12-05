use relay_protocol::{Id, Permissions, dto, permissions::Overwrite};
use sqlx::{PgConnection, PgExecutor, PgPool};

#[allow(clippy::too_many_arguments)] // mirrors the column list
fn to_dto(
    id: i64, server_id: Option<i64>, parent_id: Option<i64>, kind: i16,
    name: Option<String>, topic: Option<String>, position: i32, slowmode_sec: i32,
) -> dto::Channel {
    dto::Channel {
        id: Id(id), server_id: server_id.map(Id), parent_id: parent_id.map(Id),
        kind, name, topic, position, slowmode_sec,
    }
}

pub async fn get(db: impl PgExecutor<'_>, id: i64) -> sqlx::Result<Option<dto::Channel>> {
    let r = sqlx::query!(
        "SELECT id, server_id, parent_id, kind, name, topic, position, slowmode_sec FROM channels WHERE id = $1",
        id
    )
    .fetch_optional(db)
    .await?;
    Ok(r.map(|r| to_dto(r.id, r.server_id, r.parent_id, r.kind, r.name, r.topic, r.position, r.slowmode_sec)))
}

pub async fn list(pool: &PgPool, server: i64) -> sqlx::Result<Vec<dto::Channel>> {
    let rows = sqlx::query!(
        "SELECT id, server_id, parent_id, kind, name, topic, position, slowmode_sec FROM channels
         WHERE server_id = $1 ORDER BY position, id",
        server
    )
    .fetch_all(pool)
    .await?;
    Ok(rows
        .into_iter()
        .map(|r| to_dto(r.id, r.server_id, r.parent_id, r.kind, r.name, r.topic, r.position, r.slowmode_sec))
        .collect())
}

pub async fn is_category(pool: &PgPool, server: i64, id: i64) -> sqlx::Result<bool> {
    sqlx::query_scalar!(
        r#"SELECT EXISTS (SELECT 1 FROM channels WHERE server_id = $1 AND id = $2 AND kind = 2) AS "e!""#,
        server, id
    )
    .fetch_one(pool)
    .await
}

pub async fn count(db: impl PgExecutor<'_>, server: i64) -> sqlx::Result<i64> {
    sqlx::query_scalar!(r#"SELECT count(*) AS "n!" FROM channels WHERE server_id = $1"#, server)
        .fetch_one(db)
        .await
}

pub async fn create(db: impl PgExecutor<'_>, id: Id, server: i64, c: &dto::CreateChannel) -> sqlx::Result<()> {
    sqlx::query!(
        "INSERT INTO channels (id, server_id, parent_id, kind, name, position)
         VALUES ($1, $2, $3, $4, $5,
                 (SELECT COALESCE(MAX(position) + 1, 0) FROM channels WHERE server_id = $2))",
        id.0, server, c.parent_id.map(|p| p.0), c.kind, c.name
    )
    .execute(db)
    .await?;
    Ok(())
}

pub async fn update(pool: &PgPool, id: i64, u: &dto::UpdateChannel) -> sqlx::Result<()> {
    sqlx::query!(
        "UPDATE channels SET name = COALESCE($2, name),
                topic = CASE WHEN $3::text IS NULL THEN topic ELSE NULLIF($3, '') END,
                slowmode_sec = COALESCE($4, slowmode_sec) WHERE id = $1",
        id, u.name, u.topic, u.slowmode_sec
    )
    .execute(pool)
    .await?;
    Ok(())
}

pub async fn delete(pool: &PgPool, id: i64) -> sqlx::Result<()> {
    sqlx::query!("DELETE FROM channels WHERE id = $1", id).execute(pool).await?;
    Ok(())
}

pub struct OverwriteRow {
    pub role_id: Option<i64>,
    pub user_id: Option<i64>,
    pub overwrite: Overwrite,
}

pub async fn overwrites(db: impl PgExecutor<'_>, channel: i64) -> sqlx::Result<Vec<OverwriteRow>> {
    let rows = sqlx::query!(
        "SELECT role_id, user_id, allow, deny FROM channel_overwrites WHERE channel_id = $1",
        channel
    )
    .fetch_all(db)
    .await?;
    Ok(rows
        .into_iter()
        .map(|r| OverwriteRow {
            role_id: r.role_id,
            user_id: r.user_id,
            overwrite: Overwrite {
                allow: Permissions::from_bits_truncate(r.allow),
                deny: Permissions::from_bits_truncate(r.deny),
            },
        })
        .collect())
}

pub async fn put_overwrite(
    db: &mut PgConnection,
    server: i64,
    channel: i64,
    role: Option<i64>,
    user: Option<i64>,
    allow: i64,
    deny: i64,
) -> sqlx::Result<()> {
    sqlx::query!(
        "INSERT INTO channel_overwrites (server_id, channel_id, role_id, user_id, allow, deny)
         VALUES ($1, $2, $3, $4, $5, $6)
         ON CONFLICT (channel_id, role_id, user_id) DO UPDATE SET allow = $5, deny = $6",
        server, channel, role, user, allow, deny
    )
    .execute(db)
    .await?;
    Ok(())
}

pub async fn delete_overwrite(db: impl PgExecutor<'_>, channel: i64, target: i64) -> sqlx::Result<()> {
    sqlx::query!(
        "DELETE FROM channel_overwrites WHERE channel_id = $1 AND (role_id = $2 OR user_id = $2)",
        channel, target
    )
    .execute(db)
    .await?;
    Ok(())
}

/// Every overwrite in a server, keyed by channel id, in one query.
pub async fn server_overwrites(db: impl PgExecutor<'_>, server: i64) -> sqlx::Result<Vec<(i64, OverwriteRow)>> {
    let rows = sqlx::query!(
        "SELECT channel_id, role_id, user_id, allow, deny FROM channel_overwrites WHERE server_id = $1",
        server
    )
    .fetch_all(db)
    .await?;
    Ok(rows
        .into_iter()
        .map(|r| {
            let overwrite = Overwrite {
                allow: Permissions::from_bits_truncate(r.allow),
                deny: Permissions::from_bits_truncate(r.deny),
            };
            (r.channel_id, OverwriteRow { role_id: r.role_id, user_id: r.user_id, overwrite })
        })
        .collect())
}

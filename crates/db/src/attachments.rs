use relay_protocol::Id;
use sqlx::PgPool;

pub struct NewAttachment<'a> {
    pub id: Id,
    pub channel: i64,
    pub uploader: i64,
    pub object_key: &'a str,
    pub filename: &'a str,
    pub content_type: &'a str,
    pub size: i64,
    pub sha256: &'a [u8],
    pub width: Option<i32>,
    pub height: Option<i32>,
}

pub async fn used_bytes(pool: &PgPool, user: i64) -> sqlx::Result<i64> {
    sqlx::query_scalar!(
        r#"SELECT COALESCE(sum(size_bytes), 0)::bigint AS "n!" FROM attachments WHERE uploader_id = $1"#,
        user
    )
    .fetch_one(pool)
    .await
}

/// Recorded before any byte is written: if the upload dies at any point, the sweeper
/// removes the object once the grace period passes.
pub async fn expect_upload(pool: &PgPool, key: &str) -> sqlx::Result<()> {
    sqlx::query!(
        "INSERT INTO storage_deletions (object_key, queued_at) VALUES ($1, now() + interval '1 hour')",
        key
    )
    .execute(pool)
    .await?;
    Ok(())
}

/// Stores the row and cancels the pending deletion atomically.
pub async fn insert(pool: &PgPool, a: NewAttachment<'_>) -> sqlx::Result<()> {
    let mut tx = pool.begin().await?;
    sqlx::query!("DELETE FROM storage_deletions WHERE object_key = $1", a.object_key)
        .execute(&mut *tx)
        .await?;
    sqlx::query!(
        "INSERT INTO attachments (id, channel_id, uploader_id, object_key, filename, content_type,
                                  size_bytes, sha256, width, height)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)",
        a.id.0, a.channel, a.uploader, a.object_key, a.filename, a.content_type,
        a.size, a.sha256, a.width, a.height
    )
    .execute(&mut *tx)
    .await?;
    tx.commit().await
}

pub struct Stored {
    pub channel_id: i64,
    pub message_id: Option<i64>,
    pub uploader_id: Option<i64>,
    pub object_key: String,
    pub filename: String,
    pub content_type: String,
    pub size_bytes: i64,
}

pub async fn get(pool: &PgPool, id: i64) -> sqlx::Result<Option<Stored>> {
    sqlx::query_as!(
        Stored,
        "SELECT channel_id, message_id, uploader_id, object_key, filename, content_type, size_bytes
         FROM attachments WHERE id = $1",
        id
    )
    .fetch_optional(pool)
    .await
}

/// Uploads never attached to a message expire after an hour.
pub async fn purge_unbound(pool: &PgPool) -> sqlx::Result<()> {
    sqlx::query!("DELETE FROM attachments WHERE message_id IS NULL AND created_at < now() - interval '1 hour'")
        .execute(pool)
        .await?;
    Ok(())
}

pub async fn pending_deletions(pool: &PgPool, limit: i64) -> sqlx::Result<Vec<String>> {
    sqlx::query_scalar!("SELECT object_key FROM storage_deletions WHERE queued_at <= now() ORDER BY queued_at LIMIT $1", limit)
        .fetch_all(pool)
        .await
}

pub async fn deletion_done(pool: &PgPool, key: &str) -> sqlx::Result<()> {
    sqlx::query!("DELETE FROM storage_deletions WHERE object_key = $1", key)
        .execute(pool)
        .await?;
    Ok(())
}

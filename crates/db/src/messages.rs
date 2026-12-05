//! Messages, reactions and read markers.
use relay_protocol::{Id, dto};
use sqlx::PgPool;
use std::collections::HashMap;

pub struct NewMessage<'a> {
    pub id: Id,
    pub channel: i64,
    pub author: i64,
    pub content: &'a str,
    pub reply_to: Option<i64>,
    pub nonce: Option<&'a str>,
    pub attachments: &'a [i64],
}

pub enum Created {
    New(i64),
    /// The nonce was already used: this is the message from the first attempt.
    Duplicate(i64),
    BadAttachment,
    BadReply,
}

pub async fn find_by_nonce(pool: &PgPool, channel: i64, author: i64, nonce: &str) -> sqlx::Result<Option<i64>> {
    sqlx::query_scalar!(
        "SELECT id FROM messages WHERE channel_id = $1 AND author_id = $2 AND nonce = $3",
        channel, author, nonce
    )
    .fetch_optional(pool)
    .await
}

pub async fn create(pool: &PgPool, m: NewMessage<'_>) -> sqlx::Result<Created> {
    let mut tx = pool.begin().await?;
    if let Some(reply) = m.reply_to {
        let ok = sqlx::query!(
            "SELECT id FROM messages WHERE channel_id = $1 AND id = $2 AND deleted_at IS NULL FOR KEY SHARE",
            m.channel, reply
        )
        .fetch_optional(&mut *tx)
        .await?;
        if ok.is_none() {
            return Ok(Created::BadReply);
        }
    }
    let inserted = sqlx::query!(
        "INSERT INTO messages (id, channel_id, author_id, reply_to_id, content, nonce, attachment_count)
         VALUES ($1, $2, $3, $4, $5, $6, $7)
         ON CONFLICT (channel_id, author_id, nonce) WHERE nonce IS NOT NULL DO NOTHING",
        m.id.0, m.channel, m.author, m.reply_to, m.content, m.nonce, m.attachments.len() as i16
    )
    .execute(&mut *tx)
    .await?
    .rows_affected();
    if inserted == 0 {
        drop(tx);
        let nonce = m.nonce.unwrap_or_default();
        let id = find_by_nonce(pool, m.channel, m.author, nonce).await?;
        return id.map(Created::Duplicate).ok_or(sqlx::Error::RowNotFound);
    }
    if !m.attachments.is_empty() {
        let bound = sqlx::query!(
            "UPDATE attachments SET message_id = $1
             WHERE id = ANY($2) AND channel_id = $3 AND uploader_id = $4 AND message_id IS NULL",
            m.id.0, m.attachments, m.channel, m.author
        )
        .execute(&mut *tx)
        .await?
        .rows_affected();
        if bound != m.attachments.len() as u64 {
            return Ok(Created::BadAttachment);
        }
    }
    sqlx::query!("UPDATE dm_recipients SET closed_at = NULL WHERE channel_id = $1", m.channel)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(Created::New(m.id.0))
}

/// Newest first. `before = i64::MAX` starts at the end of the channel.
pub async fn page(pool: &PgPool, channel: i64, viewer: i64, before: i64, limit: i64) -> sqlx::Result<Vec<dto::Message>> {
    let ids = sqlx::query_scalar!(
        "SELECT id FROM messages WHERE channel_id = $1 AND id < $2 ORDER BY id DESC LIMIT $3",
        channel, before, limit
    )
    .fetch_all(pool)
    .await?;
    hydrate(pool, channel, viewer, &ids).await
}

pub async fn get(pool: &PgPool, channel: i64, viewer: i64, id: i64) -> sqlx::Result<Option<dto::Message>> {
    Ok(hydrate(pool, channel, viewer, &[id]).await?.pop())
}

/// Three queries for any page size: messages, attachments, reaction counts.
async fn hydrate(pool: &PgPool, channel: i64, viewer: i64, ids: &[i64]) -> sqlx::Result<Vec<dto::Message>> {
    let rows = sqlx::query!(
        "SELECT id, author_id, reply_to_id, content, nonce, edited_at, deleted_at
         FROM messages WHERE channel_id = $1 AND id = ANY($2) ORDER BY id DESC",
        channel, ids
    )
    .fetch_all(pool)
    .await?;

    let mut files: HashMap<i64, Vec<dto::Attachment>> = HashMap::new();
    for a in sqlx::query!(
        r#"SELECT id, message_id AS "message_id!", filename, content_type, size_bytes, width, height
           FROM attachments WHERE channel_id = $1 AND message_id = ANY($2) ORDER BY id"#,
        channel, ids
    )
    .fetch_all(pool)
    .await?
    {
        files.entry(a.message_id).or_default().push(dto::Attachment {
            id: Id(a.id), filename: a.filename, content_type: a.content_type,
            size_bytes: a.size_bytes, width: a.width, height: a.height,
        });
    }

    let mut reactions: HashMap<i64, Vec<dto::ReactionCount>> = HashMap::new();
    for r in sqlx::query!(
        r#"SELECT message_id, emoji, count(*) AS "count!", bool_or(user_id = $3) AS "me!"
           FROM message_reactions WHERE channel_id = $1 AND message_id = ANY($2)
           GROUP BY message_id, emoji ORDER BY min(created_at), emoji"#,
        channel, ids, viewer
    )
    .fetch_all(pool)
    .await?
    {
        reactions.entry(r.message_id).or_default().push(dto::ReactionCount {
            emoji: r.emoji, count: r.count, me: r.me,
        });
    }

    Ok(rows
        .into_iter()
        .map(|m| dto::Message {
            id: Id(m.id),
            channel_id: Id(channel),
            author_id: m.author_id.map(Id),
            reply_to_id: m.reply_to_id.map(Id),
            content: m.content,
            nonce: m.nonce,
            edited_at_ms: m.edited_at.map(|t| (t.unix_timestamp_nanos() / 1_000_000) as i64),
            deleted: m.deleted_at.is_some(),
            attachments: files.remove(&m.id).unwrap_or_default(),
            reactions: reactions.remove(&m.id).unwrap_or_default(),
        })
        .collect())
}

/// Author of a message that has not been deleted. Outer `None`: no such message.
pub async fn live_author(pool: &PgPool, channel: i64, id: i64) -> sqlx::Result<Option<Option<i64>>> {
    let r = sqlx::query!(
        "SELECT author_id FROM messages WHERE channel_id = $1 AND id = $2 AND deleted_at IS NULL",
        channel, id
    )
    .fetch_optional(pool)
    .await?;
    Ok(r.map(|r| r.author_id))
}

pub async fn edit(pool: &PgPool, channel: i64, id: i64, content: &str) -> sqlx::Result<bool> {
    let r = sqlx::query!(
        "UPDATE messages SET content = $3, edited_at = now()
         WHERE channel_id = $1 AND id = $2 AND deleted_at IS NULL",
        channel, id, content
    )
    .execute(pool)
    .await?;
    Ok(r.rows_affected() > 0)
}

/// Keeps a tombstone; content, reactions and files are removed.
pub async fn soft_delete(pool: &PgPool, channel: i64, id: i64) -> sqlx::Result<()> {
    let mut tx = pool.begin().await?;
    sqlx::query!(
        "UPDATE messages SET content = '', nonce = NULL, pinned = FALSE, attachment_count = 0, deleted_at = now()
         WHERE channel_id = $1 AND id = $2 AND deleted_at IS NULL",
        channel, id
    )
    .execute(&mut *tx)
    .await?;
    sqlx::query!("DELETE FROM attachments WHERE channel_id = $1 AND message_id = $2", channel, id)
        .execute(&mut *tx)
        .await?;
    sqlx::query!("DELETE FROM message_reactions WHERE channel_id = $1 AND message_id = $2", channel, id)
        .execute(&mut *tx)
        .await?;
    tx.commit().await
}

pub enum React {
    Added,
    Unchanged,
    TooMany,
    NoMessage,
}

pub const MAX_DISTINCT_REACTIONS: i64 = 20;

pub async fn react(pool: &PgPool, channel: i64, message: i64, user: i64, emoji: &str) -> sqlx::Result<React> {
    let mut tx = pool.begin().await?;
    let live = sqlx::query!(
        "SELECT id FROM messages WHERE channel_id = $1 AND id = $2 AND deleted_at IS NULL FOR NO KEY UPDATE",
        channel, message
    )
    .fetch_optional(&mut *tx)
    .await?;
    if live.is_none() {
        return Ok(React::NoMessage);
    }
    let s = sqlx::query!(
        r#"SELECT count(DISTINCT emoji) AS "distinct!", COALESCE(bool_or(emoji = $3), FALSE) AS "present!"
           FROM message_reactions WHERE channel_id = $1 AND message_id = $2"#,
        channel, message, emoji
    )
    .fetch_one(&mut *tx)
    .await?;
    if !s.present && s.distinct >= MAX_DISTINCT_REACTIONS {
        return Ok(React::TooMany);
    }
    let n = sqlx::query!(
        "INSERT INTO message_reactions (channel_id, message_id, emoji, user_id) VALUES ($1, $2, $3, $4)
         ON CONFLICT DO NOTHING",
        channel, message, emoji, user
    )
    .execute(&mut *tx)
    .await?
    .rows_affected();
    tx.commit().await?;
    Ok(if n > 0 { React::Added } else { React::Unchanged })
}

pub async fn unreact(pool: &PgPool, channel: i64, message: i64, user: i64, emoji: &str) -> sqlx::Result<bool> {
    let r = sqlx::query!(
        "DELETE FROM message_reactions WHERE channel_id = $1 AND message_id = $2 AND emoji = $3 AND user_id = $4",
        channel, message, emoji, user
    )
    .execute(pool)
    .await?;
    Ok(r.rows_affected() > 0)
}

/// Read markers only move forward.
pub async fn ack(pool: &PgPool, user: i64, channel: i64, message: i64) -> sqlx::Result<()> {
    sqlx::query!(
        "INSERT INTO read_states (user_id, channel_id, last_read_message_id) VALUES ($1, $2, $3)
         ON CONFLICT (user_id, channel_id) DO UPDATE
         SET last_read_message_id = GREATEST(read_states.last_read_message_id, $3), mention_count = 0",
        user, channel, message
    )
    .execute(pool)
    .await?;
    Ok(())
}

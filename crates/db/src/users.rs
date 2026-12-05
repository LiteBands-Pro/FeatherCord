use relay_protocol::{Id, dto};
use sqlx::{PgConnection, PgExecutor, PgPool};

pub struct Credentials {
    pub id: i64,
    pub password_hash: String,
    pub disabled: bool,
}

pub async fn create(pool: &PgPool, id: Id, username: &str, email: &str, hash: &str) -> sqlx::Result<()> {
    let mut tx = pool.begin().await?;
    sqlx::query!(
        "INSERT INTO users (id, username, email, password_hash) VALUES ($1, $2, $3, $4)",
        id.0, username, email, hash
    )
    .execute(&mut *tx)
    .await?;
    sqlx::query!("INSERT INTO user_settings (user_id) VALUES ($1)", id.0)
        .execute(&mut *tx)
        .await?;
    tx.commit().await
}

pub async fn credentials_by_email(pool: &PgPool, email: &str) -> sqlx::Result<Option<Credentials>> {
    sqlx::query_as!(
        Credentials,
        r#"SELECT id, password_hash, disabled_at IS NOT NULL AS "disabled!"
           FROM users WHERE lower(email) = lower($1)"#,
        email
    )
    .fetch_optional(pool)
    .await
}

pub async fn me(pool: &PgPool, id: i64) -> sqlx::Result<Option<dto::SelfUser>> {
    let row = sqlx::query!(
        "SELECT u.id, u.username, u.display_name, u.email,
                s.theme, s.layout, s.preferred_status, s.custom_status
         FROM users u JOIN user_settings s ON s.user_id = u.id
         WHERE u.id = $1 AND u.disabled_at IS NULL",
        id
    )
    .fetch_optional(pool)
    .await?;
    Ok(row.map(|r| dto::SelfUser {
        user: dto::User { id: Id(r.id), username: r.username, display_name: r.display_name },
        email: r.email,
        settings: dto::Settings {
            theme: r.theme,
            layout: r.layout,
            preferred_status: r.preferred_status,
            custom_status: r.custom_status,
        },
    }))
}

pub async fn update_settings(pool: &PgPool, id: i64, s: &dto::Settings) -> sqlx::Result<()> {
    sqlx::query!(
        "UPDATE user_settings SET theme = $2, layout = $3, preferred_status = $4, custom_status = $5
         WHERE user_id = $1",
        id, s.theme, s.layout, s.preferred_status, s.custom_status
    )
    .execute(pool)
    .await?;
    Ok(())
}

pub async fn by_username(db: impl PgExecutor<'_>, username: &str) -> sqlx::Result<Option<dto::User>> {
    let row = sqlx::query!(
        "SELECT id, username, display_name FROM users WHERE username = $1 AND disabled_at IS NULL",
        username
    )
    .fetch_optional(db)
    .await?;
    Ok(row.map(|r| dto::User { id: Id(r.id), username: r.username, display_name: r.display_name }))
}

pub async fn exists(pool: &PgPool, id: i64) -> sqlx::Result<bool> {
    sqlx::query_scalar!(
        r#"SELECT EXISTS (SELECT 1 FROM users WHERE id = $1 AND disabled_at IS NULL) AS "e!""#,
        id
    )
    .fetch_one(pool)
    .await
}

// ── Refresh tokens ──────────────────────────────────────────────────

pub struct NewRefresh<'a> {
    pub jti: i64,
    pub user_id: i64,
    pub family_id: i64,
    pub digest: &'a [u8],
    pub user_agent: Option<&'a str>,
    pub ttl_secs: i64,
}

pub async fn insert_refresh(db: impl PgExecutor<'_>, t: NewRefresh<'_>) -> sqlx::Result<()> {
    sqlx::query!(
        "INSERT INTO refresh_tokens (id, user_id, family_id, token_hash, user_agent, expires_at)
         VALUES ($1, $2, $3, $4, $5, now() + make_interval(secs => $6::bigint::double precision))",
        t.jti, t.user_id, t.family_id, t.digest, t.user_agent, t.ttl_secs
    )
    .execute(db)
    .await?;
    Ok(())
}

pub enum Rotation {
    Rotated,
    /// An already-used token was presented: the whole family has been revoked.
    Reused,
    Invalid,
}

/// Consumes `old_digest` and stores `next` in one transaction.
pub async fn rotate_refresh(pool: &PgPool, old_digest: &[u8], next: NewRefresh<'_>) -> sqlx::Result<Rotation> {
    let mut tx = pool.begin().await?;
    lock_family(&mut tx, next.family_id).await?;
    let row = sqlx::query!(
        r#"SELECT t.id, t.family_id, t.user_id,
                  t.used_at IS NOT NULL AS "used!",
                  (t.revoked_at IS NULL AND t.expires_at > now() AND u.disabled_at IS NULL) AS "live!"
           FROM refresh_tokens t JOIN users u ON u.id = t.user_id
           WHERE t.token_hash = $1 FOR UPDATE OF t"#,
        old_digest
    )
    .fetch_optional(&mut *tx)
    .await?;
    let Some(row) = row else { return Ok(Rotation::Invalid) };
    if row.family_id != next.family_id || row.user_id != next.user_id || !row.live {
        return Ok(Rotation::Invalid);
    }
    if row.used {
        mark_revoked(&mut *tx, row.family_id).await?;
        tx.commit().await?;
        return Ok(Rotation::Reused);
    }
    sqlx::query!("UPDATE refresh_tokens SET used_at = now() WHERE id = $1", row.id)
        .execute(&mut *tx)
        .await?;
    insert_refresh(&mut *tx, next).await?;
    tx.commit().await?;
    Ok(Rotation::Rotated)
}

/// Rotation and revocation of one session must not interleave: otherwise a token inserted
/// by an uncommitted rotation is invisible to the revoking statement and survives it.
async fn lock_family(db: &mut PgConnection, family_id: i64) -> sqlx::Result<()> {
    sqlx::query!("SELECT pg_advisory_xact_lock(hashtextextended($1::text, 1))", format!("session:{family_id}"))
        .execute(db)
        .await?;
    Ok(())
}

pub async fn revoke_family(pool: &PgPool, family_id: i64) -> sqlx::Result<()> {
    let mut tx = pool.begin().await?;
    lock_family(&mut tx, family_id).await?;
    mark_revoked(&mut *tx, family_id).await?;
    tx.commit().await
}

async fn mark_revoked(db: impl PgExecutor<'_>, family_id: i64) -> sqlx::Result<()> {
    sqlx::query!(
        "UPDATE refresh_tokens SET revoked_at = now() WHERE family_id = $1 AND revoked_at IS NULL",
        family_id
    )
    .execute(db)
    .await?;
    Ok(())
}

pub async fn purge_expired_refresh(pool: &PgPool) -> sqlx::Result<()> {
    sqlx::query!("DELETE FROM refresh_tokens WHERE expires_at < now()")
        .execute(pool)
        .await?;
    Ok(())
}

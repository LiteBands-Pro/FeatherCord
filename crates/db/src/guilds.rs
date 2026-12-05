//! Servers, membership, roles, invites and bans.
use relay_protocol::{Id, Permissions, dto};
use sqlx::{PgConnection, PgExecutor, PgPool};

/// What permission checks need to know about one member.
pub struct Standing {
    pub is_owner: bool,
    pub everyone: Permissions,
    pub roles: Vec<(i64, Permissions)>,
    pub permissions: Permissions,
    /// Highest role position; the owner outranks everyone.
    pub rank: i32,
}

fn bits(v: i64) -> Permissions {
    Permissions::from_bits_truncate(v)
}

/// Serialises membership-changing operations on one server.
pub async fn lock(db: &mut PgConnection, server: i64) -> sqlx::Result<bool> {
    Ok(sqlx::query!("SELECT id FROM servers WHERE id = $1 FOR UPDATE", server)
        .fetch_optional(db)
        .await?
        .is_some())
}

/// `None` when the user is not a member.
pub async fn standing(db: &mut PgConnection, server: i64, user: i64) -> sqlx::Result<Option<Standing>> {
    let Some(head) = sqlx::query!(
        r#"SELECT s.owner_id = m.user_id AS "is_owner!", r.permissions AS everyone
           FROM server_members m
           JOIN servers s ON s.id = m.server_id
           JOIN roles r ON r.id = s.id
           WHERE m.server_id = $1 AND m.user_id = $2"#,
        server, user
    )
    .fetch_optional(&mut *db)
    .await?
    else {
        return Ok(None);
    };
    let rows = sqlx::query!(
        "SELECT r.id, r.permissions, r.position
         FROM member_roles mr JOIN roles r ON r.id = mr.role_id
         WHERE mr.server_id = $1 AND mr.user_id = $2",
        server, user
    )
    .fetch_all(db)
    .await?;
    let rank = if head.is_owner { i32::MAX } else { rows.iter().map(|r| r.position).max().unwrap_or(0) };
    let roles: Vec<_> = rows.iter().map(|r| (r.id, bits(r.permissions))).collect();
    let everyone = bits(head.everyone);
    let permissions = relay_protocol::permissions::server_permissions(
        head.is_owner,
        everyone,
        roles.iter().map(|r| r.1),
    );
    Ok(Some(Standing { is_owner: head.is_owner, everyone, roles, permissions, rank }))
}

pub struct NewServer<'a> {
    pub id: Id,
    pub owner: i64,
    pub name: &'a str,
    pub text_channel: Id,
    pub voice_channel: Id,
}

pub const MAX_SERVERS_PER_USER: i64 = 100;

/// Locks the user row until commit, so concurrent creates and joins cannot overshoot.
async fn at_server_cap(db: &mut PgConnection, user: i64) -> sqlx::Result<bool> {
    sqlx::query!("SELECT id FROM users WHERE id = $1 FOR NO KEY UPDATE", user)
        .fetch_one(&mut *db)
        .await?;
    let n = sqlx::query_scalar!(r#"SELECT count(*) AS "n!" FROM server_members WHERE user_id = $1"#, user)
        .fetch_one(db)
        .await?;
    Ok(n >= MAX_SERVERS_PER_USER)
}

/// `false`: the owner is already in as many servers as allowed.
pub async fn create(pool: &PgPool, s: NewServer<'_>) -> sqlx::Result<bool> {
    let mut tx = pool.begin().await?;
    if at_server_cap(&mut tx, s.owner).await? {
        return Ok(false);
    }
    sqlx::query!("INSERT INTO servers (id, owner_id, name) VALUES ($1, $2, $3)", s.id.0, s.owner, s.name)
        .execute(&mut *tx)
        .await?;
    sqlx::query!("INSERT INTO server_members (server_id, user_id) VALUES ($1, $2)", s.id.0, s.owner)
        .execute(&mut *tx)
        .await?;
    sqlx::query!(
        "INSERT INTO roles (id, server_id, name, permissions) VALUES ($1, $1, '@everyone', $2)",
        s.id.0, Permissions::EVERYONE_DEFAULT.bits()
    )
    .execute(&mut *tx)
    .await?;
    sqlx::query!(
        "INSERT INTO channels (id, server_id, kind, name, position)
         VALUES ($1, $3, 0, 'general', 0), ($2, $3, 1, 'Lounge', 1)",
        s.text_channel.0, s.voice_channel.0, s.id.0
    )
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(true)
}

pub async fn get(pool: &PgPool, id: i64) -> sqlx::Result<Option<dto::Server>> {
    let r = sqlx::query!("SELECT id, owner_id, name FROM servers WHERE id = $1", id)
        .fetch_optional(pool)
        .await?;
    Ok(r.map(|r| dto::Server { id: Id(r.id), owner_id: Id(r.owner_id), name: r.name }))
}

pub async fn list_for_user(pool: &PgPool, user: i64) -> sqlx::Result<Vec<dto::Server>> {
    let rows = sqlx::query!(
        "SELECT s.id, s.owner_id, s.name FROM servers s
         JOIN server_members m ON m.server_id = s.id
         WHERE m.user_id = $1 ORDER BY m.joined_at, s.id",
        user
    )
    .fetch_all(pool)
    .await?;
    Ok(rows.into_iter().map(|r| dto::Server { id: Id(r.id), owner_id: Id(r.owner_id), name: r.name }).collect())
}

pub async fn delete(pool: &PgPool, id: i64) -> sqlx::Result<()> {
    sqlx::query!("DELETE FROM servers WHERE id = $1", id).execute(pool).await?;
    Ok(())
}

/// Keyset-paginated by user id.
pub async fn members(pool: &PgPool, server: i64, after: i64, limit: i64) -> sqlx::Result<Vec<dto::Member>> {
    let rows = sqlx::query!(
        r#"SELECT u.id, u.username, u.display_name, m.nickname,
                  ARRAY(SELECT role_id FROM member_roles mr
                        WHERE mr.server_id = m.server_id AND mr.user_id = m.user_id) AS "role_ids!"
           FROM server_members m JOIN users u ON u.id = m.user_id
           WHERE m.server_id = $1 AND m.user_id > $2
           ORDER BY m.user_id LIMIT $3"#,
        server, after, limit
    )
    .fetch_all(pool)
    .await?;
    Ok(rows
        .into_iter()
        .map(|r| dto::Member {
            user: dto::User { id: Id(r.id), username: r.username, display_name: r.display_name },
            nickname: r.nickname,
            role_ids: r.role_ids.into_iter().map(Id).collect(),
        })
        .collect())
}

/// Channel restrictions stay behind for a possible return; channel grants do not.
pub async fn remove_member(db: &mut PgConnection, server: i64, user: i64) -> sqlx::Result<bool> {
    sqlx::query!("DELETE FROM channel_overwrites WHERE server_id = $1 AND user_id = $2 AND deny = 0", server, user)
        .execute(&mut *db)
        .await?;
    sqlx::query!("UPDATE channel_overwrites SET allow = 0 WHERE server_id = $1 AND user_id = $2", server, user)
        .execute(&mut *db)
        .await?;
    let r = sqlx::query!("DELETE FROM server_members WHERE server_id = $1 AND user_id = $2", server, user)
        .execute(db)
        .await?;
    Ok(r.rows_affected() > 0)
}

pub async fn ban(db: &mut PgConnection, server: i64, user: i64, by: i64, reason: Option<&str>) -> sqlx::Result<()> {
    sqlx::query!(
        "INSERT INTO server_bans (server_id, user_id, banned_by, reason) VALUES ($1, $2, $3, $4)
         ON CONFLICT (server_id, user_id) DO UPDATE SET banned_by = $3, reason = $4",
        server, user, by, reason
    )
    .execute(&mut *db)
    .await?;
    remove_member(db, server, user).await?;
    Ok(())
}

pub async fn unban(pool: &PgPool, server: i64, user: i64) -> sqlx::Result<bool> {
    let r = sqlx::query!("DELETE FROM server_bans WHERE server_id = $1 AND user_id = $2", server, user)
        .execute(pool)
        .await?;
    Ok(r.rows_affected() > 0)
}

// ── Invites ─────────────────────────────────────────────────────────

pub async fn create_invite(
    pool: &PgPool,
    code: &str,
    server: i64,
    by: i64,
    max_uses: Option<i32>,
    expires_in_sec: Option<i64>,
) -> sqlx::Result<()> {
    sqlx::query!(
        "INSERT INTO invites (code, server_id, created_by, max_uses, expires_at)
         VALUES ($1, $2, $3, $4, now() + make_interval(secs => $5::bigint::double precision))",
        code, server, by, max_uses, expires_in_sec
    )
    .execute(pool)
    .await?;
    Ok(())
}

pub enum Join {
    Joined(i64),
    AlreadyMember(i64),
    Banned,
    Full,
    Invalid,
}

pub async fn join(pool: &PgPool, code: &str, user: i64) -> sqlx::Result<Join> {
    let Some(server) = sqlx::query_scalar!("SELECT server_id FROM invites WHERE code = $1", code)
        .fetch_optional(pool)
        .await?
    else {
        return Ok(Join::Invalid);
    };
    let mut tx = pool.begin().await?;
    // Lock order is always server, then invite.
    if !lock(&mut tx, server).await? {
        return Ok(Join::Invalid);
    }
    let usable = sqlx::query_scalar!(
        r#"SELECT ((expires_at IS NULL OR expires_at > now())
                   AND (max_uses IS NULL OR uses < max_uses)) AS "usable!"
           FROM invites WHERE code = $1 FOR UPDATE"#,
        code
    )
    .fetch_optional(&mut *tx)
    .await?;
    if usable != Some(true) {
        return Ok(Join::Invalid);
    }
    let banned = sqlx::query_scalar!(
        r#"SELECT EXISTS (SELECT 1 FROM server_bans WHERE server_id = $1 AND user_id = $2) AS "b!""#,
        server, user
    )
    .fetch_one(&mut *tx)
    .await?;
    if banned {
        return Ok(Join::Banned);
    }
    let present = sqlx::query_scalar!(
        r#"SELECT EXISTS (SELECT 1 FROM server_members WHERE server_id = $1 AND user_id = $2) AS "p!""#,
        server, user
    )
    .fetch_one(&mut *tx)
    .await?;
    if present {
        return Ok(Join::AlreadyMember(server));
    }
    if at_server_cap(&mut tx, user).await? {
        return Ok(Join::Full);
    }
    let added = sqlx::query!(
        "INSERT INTO server_members (server_id, user_id) VALUES ($1, $2) ON CONFLICT DO NOTHING",
        server, user
    )
    .execute(&mut *tx)
    .await?
    .rows_affected();
    if added == 0 {
        return Ok(Join::AlreadyMember(server));
    }
    sqlx::query!("UPDATE invites SET uses = uses + 1 WHERE code = $1", code)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(Join::Joined(server))
}

// ── Roles ───────────────────────────────────────────────────────────

pub async fn roles(pool: &PgPool, server: i64) -> sqlx::Result<Vec<dto::Role>> {
    let rows = sqlx::query!(
        "SELECT id, server_id, name, color, position, permissions FROM roles
         WHERE server_id = $1 ORDER BY position, id",
        server
    )
    .fetch_all(pool)
    .await?;
    Ok(rows
        .into_iter()
        .map(|r| dto::Role {
            id: Id(r.id), server_id: Id(r.server_id), name: r.name,
            color: r.color, position: r.position, permissions: r.permissions,
        })
        .collect())
}

pub async fn role(db: impl PgExecutor<'_>, server: i64, id: i64) -> sqlx::Result<Option<dto::Role>> {
    let r = sqlx::query!(
        "SELECT id, server_id, name, color, position, permissions FROM roles
         WHERE server_id = $1 AND id = $2",
        server, id
    )
    .fetch_optional(db)
    .await?;
    Ok(r.map(|r| dto::Role {
        id: Id(r.id), server_id: Id(r.server_id), name: r.name,
        color: r.color, position: r.position, permissions: r.permissions,
    }))
}

pub async fn role_count(db: impl PgExecutor<'_>, server: i64) -> sqlx::Result<i64> {
    sqlx::query_scalar!(r#"SELECT count(*) AS "n!" FROM roles WHERE server_id = $1"#, server)
        .fetch_one(db)
        .await
}

/// New roles start just above `@everyone`. Call with the server locked.
pub async fn create_role(db: &mut PgConnection, id: Id, server: i64, r: &dto::CreateRole) -> sqlx::Result<()> {
    sqlx::query!("UPDATE roles SET position = position + 1 WHERE server_id = $1 AND position >= 1", server)
        .execute(&mut *db)
        .await?;
    sqlx::query!(
        "INSERT INTO roles (id, server_id, name, color, position, permissions) VALUES ($1, $2, $3, $4, 1, $5)",
        id.0, server, r.name, r.color, r.permissions
    )
    .execute(db)
    .await?;
    Ok(())
}

pub async fn update_role(db: impl PgExecutor<'_>, server: i64, id: i64, u: &dto::UpdateRole) -> sqlx::Result<()> {
    sqlx::query!(
        "UPDATE roles SET name = COALESCE($3, name), color = COALESCE($4, color),
                permissions = COALESCE($5, permissions), position = COALESCE($6, position)
         WHERE server_id = $1 AND id = $2",
        server, id, u.name, u.color, u.permissions, u.position
    )
    .execute(db)
    .await?;
    Ok(())
}

pub async fn delete_role(db: impl PgExecutor<'_>, server: i64, id: i64) -> sqlx::Result<()> {
    sqlx::query!("DELETE FROM roles WHERE server_id = $1 AND id = $2", server, id)
        .execute(db)
        .await?;
    Ok(())
}

pub async fn assign_role(db: impl PgExecutor<'_>, server: i64, user: i64, role: i64) -> sqlx::Result<()> {
    sqlx::query!(
        "INSERT INTO member_roles (server_id, user_id, role_id) VALUES ($1, $2, $3) ON CONFLICT DO NOTHING",
        server, user, role
    )
    .execute(db)
    .await?;
    Ok(())
}

pub async fn unassign_role(db: impl PgExecutor<'_>, server: i64, user: i64, role: i64) -> sqlx::Result<()> {
    sqlx::query!(
        "DELETE FROM member_roles WHERE server_id = $1 AND user_id = $2 AND role_id = $3",
        server, user, role
    )
    .execute(db)
    .await?;
    Ok(())
}

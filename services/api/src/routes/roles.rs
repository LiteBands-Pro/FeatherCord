//! Role hierarchy rules:
//!  * you may only touch roles ranked below your highest one;
//!  * you may only grant or revoke permissions you hold yourself.
//!
//! Checks and writes share one transaction with the server row locked.
use crate::access::Require as _;
use super::text;
use crate::{AppState, access, error::{ApiError, ApiResult}, events, extract::AuthUser};
use axum::{Json, extract::{Path, State}, http::StatusCode};
use relay_db::{channels, guilds::{self, Standing}};
use relay_protocol::{Id, Permissions, dto};
use serde_json::json;
use sqlx::PgConnection;

const MAX_ROLES: i64 = 250;

fn parse(bits: i64) -> ApiResult<Permissions> {
    Permissions::from_bits(bits).ok_or(ApiError::BadRequest("unknown permission bits"))
}

fn may_change(actor: Permissions, old: Permissions, new: Permissions) -> ApiResult<()> {
    if actor.contains(old.symmetric_difference(new)) {
        Ok(())
    } else {
        Err(ApiError::Forbidden("cannot change permissions you do not have"))
    }
}

fn outranks(me: &Standing, position: i32) -> ApiResult<()> {
    if position < me.rank { Ok(()) } else { Err(ApiError::Forbidden("role ranks at or above you")) }
}

/// A role also carries channel overwrites. Handing it out, taking it away or deleting it
/// changes those, so the actor must hold each affected bit in each affected channel.
async fn may_move_overwrites(
    db: &mut PgConnection,
    me: &Standing,
    server: i64,
    actor: i64,
    role: i64,
) -> ApiResult<()> {
    let all = channels::server_overwrites(db, server).await?;
    for (channel, row) in all.iter().filter(|(_, r)| r.role_id == Some(role)) {
        let here = all.iter().filter(|(c, _)| c == channel).map(|(_, r)| r);
        let mine = access::resolve(me, server, actor, here);
        may_change(mine, Permissions::empty(), row.overwrite.allow | row.overwrite.deny)?;
    }
    Ok(())
}

fn check_color(c: Option<i32>) -> ApiResult<()> {
    match c {
        Some(c) if !(0..=0xFF_FFFF).contains(&c) => Err(ApiError::BadRequest("invalid color")),
        _ => Ok(()),
    }
}

pub async fn create(
    State(state): State<AppState>,
    user: AuthUser,
    Path(server): Path<i64>,
    Json(mut body): Json<dto::CreateRole>,
) -> ApiResult<(StatusCode, Json<dto::Role>)> {
    body.name = text(&body.name, 1, 100, "name must be 1 to 100 characters")?.to_owned();
    check_color(body.color)?;
    let wanted = parse(body.permissions)?;
    let mut tx = state.db.begin().await?;
    guilds::lock(&mut tx, server).await?;
    let me = access::member(&mut tx, server, user.id).await?;
    access::require(me.permissions, Permissions::MANAGE_ROLES)?;
    // The new role lands at position 1 and pushes the others up, so the creator needs a real role.
    if me.rank < 1 {
        return Err(ApiError::Forbidden("role ranks at or above you"));
    }
    may_change(me.permissions, Permissions::empty(), wanted)?;
    if guilds::role_count(&mut *tx, server).await? >= MAX_ROLES {
        return Err(ApiError::Forbidden("role limit reached"));
    }
    let id = state.ids.next_id();
    guilds::create_role(&mut tx, id, server, &body).await?;
    let role = guilds::role(&mut *tx, server, id.0).await?.ok_or(ApiError::NotFound)?;
    tx.commit().await?;
    events::guild(&state, server, "ROLE_CREATE", &role).await;
    Ok((StatusCode::CREATED, Json(role)))
}

pub async fn update(
    State(state): State<AppState>,
    user: AuthUser,
    Path((server, id)): Path<(i64, i64)>,
    Json(mut body): Json<dto::UpdateRole>,
) -> ApiResult<Json<dto::Role>> {
    if let Some(n) = &body.name {
        body.name = Some(text(n, 1, 100, "name must be 1 to 100 characters")?.to_owned());
    }
    check_color(body.color)?;
    let mut tx = state.db.begin().await?;
    guilds::lock(&mut tx, server).await?;
    let me = access::member(&mut tx, server, user.id).await?;
    access::require(me.permissions, Permissions::MANAGE_ROLES)?;
    let role = guilds::role(&mut *tx, server, id).await?.ok_or(ApiError::NotFound)?;
    outranks(&me, role.position)?;
    if id == server && (body.name.is_some() || body.position.is_some()) {
        return Err(ApiError::BadRequest("@everyone cannot be renamed or moved"));
    }
    if let Some(p) = body.position {
        if p < 1 {
            return Err(ApiError::BadRequest("position must be at least 1"));
        }
        outranks(&me, p)?;
    }
    if let Some(bits) = body.permissions {
        may_change(me.permissions, Permissions::from_bits_truncate(role.permissions), parse(bits)?)?;
    }
    guilds::update_role(&mut *tx, server, id, &body).await?;
    let role = guilds::role(&mut *tx, server, id).await?.ok_or(ApiError::NotFound)?;
    tx.commit().await?;
    events::guild(&state, server, "ROLE_UPDATE", &role).await;
    Ok(Json(role))
}

pub async fn delete(
    State(state): State<AppState>,
    user: AuthUser,
    Path((server, id)): Path<(i64, i64)>,
) -> ApiResult<StatusCode> {
    let mut tx = state.db.begin().await?;
    guilds::lock(&mut tx, server).await?;
    let me = access::member(&mut tx, server, user.id).await?;
    access::require(me.permissions, Permissions::MANAGE_ROLES)?;
    if id == server {
        return Err(ApiError::BadRequest("@everyone cannot be deleted"));
    }
    let role = guilds::role(&mut *tx, server, id).await?.ok_or(ApiError::NotFound)?;
    outranks(&me, role.position)?;
    may_change(me.permissions, Permissions::from_bits_truncate(role.permissions), Permissions::empty())?;
    may_move_overwrites(&mut tx, &me, server, user.id, id).await?;
    guilds::delete_role(&mut *tx, server, id).await?;
    tx.commit().await?;
    events::guild(&state, server, "ROLE_DELETE", &json!({ "server_id": Id(server), "id": Id(id) })).await;
    Ok(StatusCode::NO_CONTENT)
}

async fn membership(state: AppState, actor: i64, server: i64, target: i64, role: i64, add: bool) -> ApiResult<StatusCode> {
    let mut tx = state.db.begin().await?;
    guilds::lock(&mut tx, server).await?;
    let me = access::member(&mut tx, server, actor).await?;
    access::require(me.permissions, Permissions::MANAGE_ROLES)?;
    if role == server {
        return Err(ApiError::BadRequest("@everyone is implicit"));
    }
    let r = guilds::role(&mut *tx, server, role).await?.ok_or(ApiError::NotFound)?;
    outranks(&me, r.position)?;
    // Otherwise a low-ranked role carrying extra power could be self-assigned.
    may_change(me.permissions, Permissions::empty(), Permissions::from_bits_truncate(r.permissions))?;
    may_move_overwrites(&mut tx, &me, server, actor, role).await?;
    access::member(&mut tx, server, target).await?;
    if add {
        guilds::assign_role(&mut *tx, server, target, role).await?;
    } else {
        guilds::unassign_role(&mut *tx, server, target, role).await?;
    }
    tx.commit().await?;
    let data = json!({ "server_id": Id(server), "user_id": Id(target), "role_id": Id(role), "added": add });
    events::guild(&state, server, "MEMBER_ROLE_UPDATE", &data).await;
    Ok(StatusCode::NO_CONTENT)
}

pub async fn assign(
    State(state): State<AppState>,
    user: AuthUser,
    Path((server, target, role)): Path<(i64, i64, i64)>,
) -> ApiResult<StatusCode> {
    membership(state, user.id, server, target, role, true).await
}

pub async fn unassign(
    State(state): State<AppState>,
    user: AuthUser,
    Path((server, target, role)): Path<(i64, i64, i64)>,
) -> ApiResult<StatusCode> {
    membership(state, user.id, server, target, role, false).await
}

/// `new = None` removes the overwrite.
async fn overwrite(
    state: AppState,
    actor: i64,
    channel: i64,
    target: i64,
    new: Option<(bool, Permissions, Permissions)>,
) -> ApiResult<StatusCode> {
    let server = access::channel(&state, actor, channel)
        .await?
        .channel
        .server_id
        .ok_or(ApiError::BadRequest("direct messages have no overwrites"))?
        .0;
    let mut tx = state.db.begin().await?;
    guilds::lock(&mut tx, server).await?;
    let a = access::channel_on(&mut tx, actor, channel).await?;
    a.require(Permissions::MANAGE_ROLES)?;
    let me = access::member(&mut tx, server, actor).await?;
    let rows = channels::overwrites(&mut *tx, channel).await?;
    let old = rows.iter().find(|r| r.role_id == Some(target) || r.user_id == Some(target));
    let is_role = match (new, old) {
        (Some((is_role, ..)), _) => is_role,
        (None, Some(o)) => o.role_id.is_some(),
        (None, None) => return Err(ApiError::NotFound),
    };
    if is_role {
        let r = guilds::role(&mut *tx, server, target).await?.ok_or(ApiError::NotFound)?;
        if target != server {
            outranks(&me, r.position)?;
        }
    } else {
        match guilds::standing(&mut tx, server, target).await? {
            Some(them) if target != actor => outranks(&me, them.rank)?,
            Some(_) => {}
            // A departed member's leftover restriction can be removed, not edited.
            None if new.is_none() => {}
            None => return Err(ApiError::NotFound),
        }
    }
    let (old_allow, old_deny) = old.map_or((Permissions::empty(), Permissions::empty()), |o| {
        (o.overwrite.allow, o.overwrite.deny)
    });
    let (allow, deny) = new.map_or((Permissions::empty(), Permissions::empty()), |(_, a, d)| (a, d));
    may_change(a.permissions, old_allow, allow)?;
    may_change(a.permissions, old_deny, deny)?;
    if new.is_some() {
        let (role, user) = if is_role { (Some(target), None) } else { (None, Some(target)) };
        channels::put_overwrite(&mut tx, server, channel, role, user, allow.bits(), deny.bits()).await?;
    } else {
        channels::delete_overwrite(&mut *tx, channel, target).await?;
    }
    tx.commit().await?;
    let data = json!({ "channel_id": Id(channel) });
    events::guild(&state, server, "CHANNEL_PERMISSIONS_UPDATE", &data).await;
    Ok(StatusCode::NO_CONTENT)
}

pub async fn put_overwrite(
    State(state): State<AppState>,
    user: AuthUser,
    Path((channel, target)): Path<(i64, i64)>,
    Json(body): Json<dto::PutOverwrite>,
) -> ApiResult<StatusCode> {
    let is_role = match body.kind.as_str() {
        "role" => true,
        "member" => false,
        _ => return Err(ApiError::BadRequest("kind must be role or member")),
    };
    let (allow, deny) = (parse(body.allow)?, parse(body.deny)?);
    if allow.intersects(deny) || (allow | deny).intersects(Permissions::SERVER_ONLY) {
        return Err(ApiError::BadRequest("invalid overwrite"));
    }
    overwrite(state, user.id, channel, target, Some((is_role, allow, deny))).await
}

pub async fn delete_overwrite(
    State(state): State<AppState>,
    user: AuthUser,
    Path((channel, target)): Path<(i64, i64)>,
) -> ApiResult<StatusCode> {
    overwrite(state, user.id, channel, target, None).await
}

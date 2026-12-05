use super::text;
use crate::{AppState, access, error::{ApiError, ApiResult}, events, extract::{AuthUser, limit}};
use axum::{Json, extract::{Path, Query, State}, http::StatusCode};
use rand::distr::{Alphanumeric, SampleString};
use relay_db::{channels, guilds, users};
use relay_protocol::{Id, Permissions, dto};
use serde::Deserialize;
use serde_json::json;

pub async fn create(
    State(state): State<AppState>,
    user: AuthUser,
    Json(body): Json<dto::CreateServer>,
) -> ApiResult<(StatusCode, Json<dto::Server>)> {
    let name = text(&body.name, 2, 100, "name must be 2 to 100 characters")?;
    limit(&state, &format!("create-server:{}", user.id), 10, 3_600_000).await?;
    let id = state.ids.next_id();
    let created = guilds::create(&state.db, guilds::NewServer {
        id,
        owner: user.id,
        name,
        text_channel: state.ids.next_id(),
        voice_channel: state.ids.next_id(),
    })
    .await?;
    if !created {
        return Err(ApiError::Forbidden("server limit reached"));
    }
    let server = dto::Server { id, owner_id: Id(user.id), name: name.into() };
    events::users(&state, &[user.id], "SERVER_CREATE", &server).await;
    Ok((StatusCode::CREATED, Json(server)))
}

pub async fn list(State(state): State<AppState>, user: AuthUser) -> ApiResult<Json<Vec<dto::Server>>> {
    Ok(Json(guilds::list_for_user(&state.db, user.id).await?))
}

/// Only channels the caller can see are included.
pub async fn detail(
    State(state): State<AppState>,
    user: AuthUser,
    Path(server): Path<i64>,
) -> ApiResult<Json<dto::ServerDetail>> {
    let standing = access::member(&mut *state.db.acquire().await?, server, user.id).await?;
    let info = guilds::get(&state.db, server).await?.ok_or(ApiError::NotFound)?;
    let overwrites = channels::server_overwrites(&state.db, server).await?;
    let mut list = channels::list(&state.db, server).await?;
    list.retain(|c| {
        let rows = overwrites.iter().filter(|(id, _)| *id == c.id.0).map(|(_, r)| r);
        access::resolve(&standing, server, user.id, rows).contains(Permissions::VIEW_CHANNEL)
    });
    Ok(Json(dto::ServerDetail {
        server: info,
        channels: list,
        roles: guilds::roles(&state.db, server).await?,
        permissions: standing.permissions.bits(),
    }))
}

pub async fn delete(State(state): State<AppState>, user: AuthUser, Path(server): Path<i64>) -> ApiResult<StatusCode> {
    let standing = access::member(&mut *state.db.acquire().await?, server, user.id).await?;
    if !standing.is_owner {
        return Err(ApiError::Forbidden("only the owner can delete a server"));
    }
    guilds::delete(&state.db, server).await?;
    events::guild(&state, server, "SERVER_DELETE", &json!({ "id": Id(server) })).await;
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Deserialize)]
pub struct Page {
    after: Option<Id>,
    limit: Option<i64>,
}

pub async fn members(
    State(state): State<AppState>,
    user: AuthUser,
    Path(server): Path<i64>,
    Query(page): Query<Page>,
) -> ApiResult<Json<Vec<dto::Member>>> {
    access::member(&mut *state.db.acquire().await?, server, user.id).await?;
    let after = page.after.map_or(0, |i| i.0);
    let limit = page.limit.unwrap_or(100).clamp(1, 200);
    Ok(Json(guilds::members(&state.db, server, after, limit).await?))
}

/// Removing yourself is "leave"; removing someone else is "kick".
pub async fn remove_member(
    State(state): State<AppState>,
    user: AuthUser,
    Path((server, target)): Path<(i64, i64)>,
) -> ApiResult<StatusCode> {
    let mut tx = state.db.begin().await?;
    guilds::lock(&mut tx, server).await?;
    let me = access::member(&mut tx, server, user.id).await?;
    if target == user.id {
        if me.is_owner {
            return Err(ApiError::Forbidden("the owner cannot leave"));
        }
    } else {
        access::require(me.permissions, Permissions::KICK_MEMBERS)?;
        let them = access::member(&mut tx, server, target).await?;
        if them.rank >= me.rank {
            return Err(ApiError::Forbidden("member ranks at or above you"));
        }
    }
    guilds::remove_member(&mut tx, server, target).await?;
    tx.commit().await?;
    let data = json!({ "server_id": Id(server), "user_id": Id(target) });
    events::guild(&state, server, "MEMBER_REMOVE", &data).await;
    events::users(&state, &[target], "SERVER_DELETE", &json!({ "id": Id(server) })).await;
    Ok(StatusCode::NO_CONTENT)
}

pub async fn ban(
    State(state): State<AppState>,
    user: AuthUser,
    Path((server, target)): Path<(i64, i64)>,
    Json(body): Json<dto::BanRequest>,
) -> ApiResult<StatusCode> {
    let reason = body.reason.as_deref().map(|r| text(r, 0, 512, "reason is too long")).transpose()?;
    if target == user.id {
        return Err(ApiError::BadRequest("cannot ban yourself"));
    }
    if !users::exists(&state.db, target).await? {
        return Err(ApiError::NotFound);
    }
    let mut tx = state.db.begin().await?;
    guilds::lock(&mut tx, server).await?;
    let me = access::member(&mut tx, server, user.id).await?;
    access::require(me.permissions, Permissions::BAN_MEMBERS)?;
    if guilds::standing(&mut tx, server, target).await?.is_some_and(|t| t.rank >= me.rank) {
        return Err(ApiError::Forbidden("member ranks at or above you"));
    }
    guilds::ban(&mut tx, server, target, user.id, reason).await?;
    tx.commit().await?;
    let data = json!({ "server_id": Id(server), "user_id": Id(target) });
    events::guild(&state, server, "MEMBER_REMOVE", &data).await;
    events::users(&state, &[target], "SERVER_DELETE", &json!({ "id": Id(server) })).await;
    Ok(StatusCode::NO_CONTENT)
}

pub async fn unban(
    State(state): State<AppState>,
    user: AuthUser,
    Path((server, target)): Path<(i64, i64)>,
) -> ApiResult<StatusCode> {
    let me = access::member(&mut *state.db.acquire().await?, server, user.id).await?;
    access::require(me.permissions, Permissions::BAN_MEMBERS)?;
    if guilds::unban(&state.db, server, target).await? {
        Ok(StatusCode::NO_CONTENT)
    } else {
        Err(ApiError::NotFound)
    }
}

pub async fn create_invite(
    State(state): State<AppState>,
    user: AuthUser,
    Path(server): Path<i64>,
    Json(body): Json<dto::CreateInvite>,
) -> ApiResult<(StatusCode, Json<dto::Invite>)> {
    let me = access::member(&mut *state.db.acquire().await?, server, user.id).await?;
    access::require(me.permissions, Permissions::CREATE_INVITE)?;
    let ttl = body.expires_in_sec.unwrap_or(7 * 86_400);
    if !(60..=30 * 86_400).contains(&ttl) || body.max_uses.is_some_and(|n| !(1..=1000).contains(&n)) {
        return Err(ApiError::BadRequest("invite limits out of range"));
    }
    let code = Alphanumeric.sample_string(&mut rand::rng(), 16);
    guilds::create_invite(&state.db, &code, server, user.id, body.max_uses, Some(ttl)).await?;
    Ok((StatusCode::CREATED, Json(dto::Invite { code, server_id: Id(server) })))
}

pub async fn join(
    State(state): State<AppState>,
    user: AuthUser,
    Path(code): Path<String>,
) -> ApiResult<Json<dto::Server>> {
    limit(&state, &format!("join:{}", user.id), 10, 60_000).await?;
    if !(8..=32).contains(&code.len()) || !code.bytes().all(|b| b.is_ascii_alphanumeric()) {
        return Err(ApiError::NotFound);
    }
    let (server, joined) = match guilds::join(&state.db, &code, user.id).await? {
        guilds::Join::Joined(s) => (s, true),
        guilds::Join::AlreadyMember(s) => (s, false),
        guilds::Join::Banned => return Err(ApiError::Forbidden("you are banned from this server")),
        guilds::Join::Full => return Err(ApiError::Forbidden("server limit reached")),
        guilds::Join::Invalid => return Err(ApiError::NotFound),
    };
    let info = guilds::get(&state.db, server).await?.ok_or(ApiError::NotFound)?;
    if joined {
        let data = json!({ "server_id": Id(server), "user_id": Id(user.id) });
        events::guild(&state, server, "MEMBER_ADD", &data).await;
        events::users(&state, &[user.id], "SERVER_CREATE", &info).await;
    }
    Ok(Json(info))
}

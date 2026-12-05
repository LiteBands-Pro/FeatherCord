use super::text;
use crate::{AppState, access, error::{ApiError, ApiResult}, events, extract::{AuthUser, limit}};
use axum::{Json, extract::{Path, State}, http::StatusCode};
use relay_db::{social, users};
use relay_protocol::{Id, dto::{self, channel_kind}};
use serde_json::json;

const MAX_GROUP: usize = 10;

async fn other(state: &AppState, me: i64, id: i64) -> ApiResult<()> {
    if me == id {
        return Err(ApiError::BadRequest("that is you"));
    }
    if !users::exists(&state.db, id).await? {
        return Err(ApiError::NotFound);
    }
    Ok(())
}

pub async fn lookup(
    State(state): State<AppState>,
    user: AuthUser,
    Path(username): Path<String>,
) -> ApiResult<Json<dto::User>> {
    limit(&state, &format!("lookup:{}", user.id), 20, 60_000).await?;
    let found = users::by_username(&state.db, &username.to_ascii_lowercase()).await?;
    Ok(Json(found.ok_or(ApiError::NotFound)?))
}

pub async fn relationships(State(state): State<AppState>, user: AuthUser) -> ApiResult<Json<Vec<dto::Relationship>>> {
    Ok(Json(social::relationships(&state.db, user.id).await?))
}

async fn changed(state: &AppState, ids: &[i64]) {
    events::users(state, ids, "RELATIONSHIPS_UPDATE", &json!({})).await;
}

pub async fn befriend(State(state): State<AppState>, user: AuthUser, Path(id): Path<i64>) -> ApiResult<StatusCode> {
    limit(&state, &format!("friend:{}", user.id), 20, 60_000).await?;
    other(&state, user.id, id).await?;
    social::befriend(&state.db, user.id, id).await?.ok_or(ApiError::Forbidden("not possible"))?;
    changed(&state, &[user.id, id]).await;
    Ok(StatusCode::NO_CONTENT)
}

pub async fn unfriend(State(state): State<AppState>, user: AuthUser, Path(id): Path<i64>) -> ApiResult<StatusCode> {
    social::unfriend(&state.db, user.id, id).await?;
    changed(&state, &[user.id, id]).await;
    Ok(StatusCode::NO_CONTENT)
}

pub async fn block(State(state): State<AppState>, user: AuthUser, Path(id): Path<i64>) -> ApiResult<StatusCode> {
    other(&state, user.id, id).await?;
    social::block(&state.db, user.id, id).await?;
    changed(&state, &[user.id, id]).await;
    Ok(StatusCode::NO_CONTENT)
}

pub async fn unblock(State(state): State<AppState>, user: AuthUser, Path(id): Path<i64>) -> ApiResult<StatusCode> {
    social::unblock(&state.db, user.id, id).await?;
    changed(&state, &[user.id]).await;
    Ok(StatusCode::NO_CONTENT)
}

pub async fn list_dms(State(state): State<AppState>, user: AuthUser) -> ApiResult<Json<Vec<dto::DmChannel>>> {
    Ok(Json(social::list_dms(&state.db, user.id).await?))
}

async fn describe(state: &AppState, viewer: i64, channel: i64) -> ApiResult<dto::DmChannel> {
    social::list_dms(&state.db, viewer)
        .await?
        .into_iter()
        .find(|c| c.id.0 == channel)
        .ok_or(ApiError::NotFound)
}

/// Requires friendship or a shared server, and no block in either direction.
pub async fn open_dm(
    State(state): State<AppState>,
    user: AuthUser,
    Json(body): Json<dto::OpenDm>,
) -> ApiResult<Json<dto::DmChannel>> {
    limit(&state, &format!("dm:{}", user.id), 20, 60_000).await?;
    let to = body.recipient_id.0;
    other(&state, user.id, to).await?;
    let reachable = social::are_friends(&state.db, user.id, to).await?
        || social::share_server(&state.db, user.id, to).await?;
    if !reachable || social::blocked_between(&state.db, user.id, to).await? {
        return Err(ApiError::Forbidden("cannot message this user"));
    }
    let id = social::open_dm(&state.db, state.ids.next_id(), user.id, to).await?;
    let channel = describe(&state, user.id, id).await?;
    events::users(&state, &[user.id], "CHANNEL_CREATE", &channel).await;
    Ok(Json(channel))
}

/// Group DMs can only be started with friends.
pub async fn create_group(
    State(state): State<AppState>,
    user: AuthUser,
    Json(body): Json<dto::CreateGroupDm>,
) -> ApiResult<(StatusCode, Json<dto::DmChannel>)> {
    limit(&state, &format!("group:{}", user.id), 5, 60_000).await?;
    let name = body.name.as_deref().map(|n| text(n, 1, 100, "name must be 1 to 100 characters")).transpose()?;
    let mut ids: Vec<i64> = body.recipient_ids.iter().map(|i| i.0).filter(|i| *i != user.id).collect();
    ids.sort_unstable();
    ids.dedup();
    if ids.is_empty() || ids.len() >= MAX_GROUP {
        return Err(ApiError::BadRequest("a group needs 2 to 10 people"));
    }
    for (n, &a) in ids.iter().enumerate() {
        if !social::are_friends(&state.db, user.id, a).await? {
            return Err(ApiError::Forbidden("you can only add friends"));
        }
        for &b in &ids[n + 1..] {
            if social::blocked_between(&state.db, a, b).await? {
                return Err(ApiError::Forbidden("these users cannot share a group"));
            }
        }
    }
    ids.push(user.id);
    let id = state.ids.next_id();
    social::create_group(&state.db, id, user.id, name, &ids).await?;
    let channel = describe(&state, user.id, id.0).await?;
    events::users(&state, &ids, "CHANNEL_CREATE", &channel).await;
    Ok((StatusCode::CREATED, Json(channel)))
}

pub async fn leave_group(State(state): State<AppState>, user: AuthUser, Path(id): Path<i64>) -> ApiResult<StatusCode> {
    let a = access::channel(&state, user.id, id).await?;
    if a.channel.kind != channel_kind::GROUP_DM {
        return Err(ApiError::BadRequest("not a group"));
    }
    social::leave_group(&state.db, id, user.id).await?;
    let data = json!({ "channel_id": Id(id), "user_id": Id(user.id) });
    events::users(&state, &a.recipients, "CHANNEL_RECIPIENT_REMOVE", &data).await;
    Ok(StatusCode::NO_CONTENT)
}

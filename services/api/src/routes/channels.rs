use crate::access::Require as _;
use super::text;
use crate::{AppState, access, error::{ApiError, ApiResult}, events, extract::AuthUser};
use axum::{Json, extract::{Path, State}, http::StatusCode};
use relay_db::{channels, guilds};
use relay_protocol::{Id, Permissions, dto::{self, channel_kind}};
use serde_json::json;

const MAX_CHANNELS: i64 = 500;

pub async fn create(
    State(state): State<AppState>,
    user: AuthUser,
    Path(server): Path<i64>,
    Json(mut body): Json<dto::CreateChannel>,
) -> ApiResult<(StatusCode, Json<dto::Channel>)> {
    let me = access::member(&mut *state.db.acquire().await?, server, user.id).await?;
    access::require(me.permissions, Permissions::MANAGE_CHANNELS)?;
    body.name = text(&body.name, 1, 100, "name must be 1 to 100 characters")?.to_owned();
    if !matches!(body.kind, channel_kind::TEXT | channel_kind::VOICE | channel_kind::CATEGORY) {
        return Err(ApiError::BadRequest("invalid channel kind"));
    }
    if let Some(parent) = body.parent_id
        && (body.kind == channel_kind::CATEGORY || !channels::is_category(&state.db, server, parent.0).await?)
    {
        return Err(ApiError::BadRequest("invalid parent category"));
    }
    let mut tx = state.db.begin().await?;
    guilds::lock(&mut tx, server).await?;
    if channels::count(&mut *tx, server).await? >= MAX_CHANNELS {
        return Err(ApiError::Forbidden("channel limit reached"));
    }
    let id = state.ids.next_id();
    channels::create(&mut *tx, id, server, &body).await?;
    tx.commit().await?;
    let channel = channels::get(&state.db, id.0).await?.ok_or(ApiError::NotFound)?;
    events::guild_channel(&state, server, id.0, "CHANNEL_CREATE", &channel).await;
    Ok((StatusCode::CREATED, Json(channel)))
}

pub async fn update(
    State(state): State<AppState>,
    user: AuthUser,
    Path(id): Path<i64>,
    Json(mut body): Json<dto::UpdateChannel>,
) -> ApiResult<Json<dto::Channel>> {
    let a = access::channel(&state, user.id, id).await?;
    let server = a.channel.server_id.ok_or(ApiError::BadRequest("not a server channel"))?.0;
    a.require(Permissions::MANAGE_CHANNELS)?;
    if let Some(n) = &body.name {
        body.name = Some(text(n, 1, 100, "name must be 1 to 100 characters")?.to_owned());
    }
    if let Some(t) = &body.topic {
        // An empty string clears the topic.
        body.topic = Some(text(t, 0, 1024, "topic is too long")?.to_owned());
    }
    channels::update(&state.db, id, &body).await?;
    let channel = channels::get(&state.db, id).await?.ok_or(ApiError::NotFound)?;
    events::guild_channel(&state, server, id, "CHANNEL_UPDATE", &channel).await;
    Ok(Json(channel))
}

pub async fn delete(State(state): State<AppState>, user: AuthUser, Path(id): Path<i64>) -> ApiResult<StatusCode> {
    let a = access::channel(&state, user.id, id).await?;
    let server = a.channel.server_id.ok_or(ApiError::BadRequest("not a server channel"))?.0;
    a.require(Permissions::MANAGE_CHANNELS)?;
    channels::delete(&state.db, id).await?;
    let data = json!({ "id": Id(id), "server_id": Id(server) });
    events::guild(&state, server, "CHANNEL_DELETE", &data).await;
    Ok(StatusCode::NO_CONTENT)
}

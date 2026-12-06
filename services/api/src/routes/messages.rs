use crate::access::Require as _;
use super::text;
use crate::{AppState, access::{self, ChannelAccess}, error::{ApiError, ApiResult}, events, extract::{AuthUser, limit}};
use axum::{Json, extract::{Path, Query, State}, http::StatusCode};
use relay_db::messages::{self, Created, React};
use relay_protocol::{Id, Permissions as P, dto::{self, channel_kind}};
use serde::Deserialize;
use serde_json::json;

const MAX_CONTENT: usize = 4000;
const MAX_ATTACHMENTS: usize = 10;

fn messageable(a: &ChannelAccess) -> ApiResult<()> {
    if a.channel.kind == channel_kind::CATEGORY {
        return Err(ApiError::BadRequest("categories hold no messages"));
    }
    Ok(())
}

#[derive(Deserialize)]
pub struct Page {
    before: Option<Id>,
    limit: Option<i64>,
}

pub async fn list(
    State(state): State<AppState>,
    user: AuthUser,
    Path(channel): Path<i64>,
    Query(q): Query<Page>,
) -> ApiResult<Json<Vec<dto::Message>>> {
    let a = access::channel(&state, user.id, channel).await?;
    a.require(P::READ_HISTORY)?;
    let before = q.before.map_or(i64::MAX, |i| i.0);
    let limit = q.limit.unwrap_or(50).clamp(1, 100);
    Ok(Json(messages::page(&state.db, channel, user.id, before, limit).await?))
}

async fn fetch(state: &AppState, channel: i64, viewer: i64, id: i64) -> ApiResult<dto::Message> {
    messages::get(&state.db, channel, viewer, id).await?.ok_or(ApiError::NotFound)
}

pub async fn create(
    State(state): State<AppState>,
    user: AuthUser,
    Path(channel): Path<i64>,
    Json(body): Json<dto::CreateMessage>,
) -> ApiResult<(StatusCode, Json<dto::Message>)> {
    let a = access::channel(&state, user.id, channel).await?;
    messageable(&a)?;
    a.require(P::SEND_MESSAGES)?;
    let content = text(&body.content, 0, MAX_CONTENT, "message is too long")?;
    let files: Vec<i64> = body.attachment_ids.iter().map(|i| i.0).collect();
    if content.is_empty() && files.is_empty() {
        return Err(ApiError::BadRequest("message is empty"));
    }
    if files.len() > MAX_ATTACHMENTS || (1..files.len()).any(|i| files[..i].contains(&files[i])) {
        return Err(ApiError::BadRequest("too many or repeated attachments"));
    }
    if !files.is_empty() {
        a.require(P::ATTACH_FILES)?;
    }
    if body.reply_to_id.is_some() {
        a.require(P::READ_HISTORY)?;
    }
    let nonce = body.nonce.as_deref();
    if nonce.is_some_and(|n| n.is_empty() || n.len() > 64 || n.contains('\0')) {
        return Err(ApiError::BadRequest("invalid nonce"));
    }
    // A retry returns the original and does not count against slowmode.
    if let Some(n) = nonce
        && let Some(id) = messages::find_by_nonce(&state.db, channel, user.id, n).await?
    {
        return Ok((StatusCode::OK, Json(fetch(&state, channel, user.id, id).await?)));
    }
    limit(&state, &format!("send:{}:{channel}", user.id), 5, 5_000).await?;
    let slow = a.channel.slowmode_sec;
    if slow > 0 && !a.permissions.intersects(P::MANAGE_MESSAGES | P::MANAGE_CHANNELS) {
        limit(&state, &format!("slow:{}:{channel}", user.id), 1, slow as u64 * 1000).await?;
    }
    let created = messages::create(&state.db, messages::NewMessage {
        id: state.ids.next_id(),
        channel,
        author: user.id,
        content,
        reply_to: body.reply_to_id.map(|i| i.0),
        nonce,
        attachments: &files,
    })
    .await?;
    match created {
        Created::New(id) => {
            let message = fetch(&state, channel, user.id, id).await?;
            events::channel(&state, &a, "MESSAGE_CREATE", &message).await;
            Ok((StatusCode::CREATED, Json(message)))
        }
        Created::Duplicate(id) => Ok((StatusCode::OK, Json(fetch(&state, channel, user.id, id).await?))),
        Created::BadAttachment => Err(ApiError::BadRequest("attachment unavailable")),
        Created::BadReply => Err(ApiError::BadRequest("cannot reply to that message")),
    }
}

pub async fn edit(
    State(state): State<AppState>,
    user: AuthUser,
    Path((channel, id)): Path<(i64, i64)>,
    Json(body): Json<dto::EditMessage>,
) -> ApiResult<Json<dto::Message>> {
    let a = access::channel(&state, user.id, channel).await?;
    a.require(P::SEND_MESSAGES)?;
    let content = text(&body.content, 1, MAX_CONTENT, "message must be 1 to 4000 characters")?;
    let author = messages::live_author(&state.db, channel, id).await?.ok_or(ApiError::NotFound)?;
    if author != Some(user.id) {
        return Err(ApiError::Forbidden("only the author can edit"));
    }
    if !messages::edit(&state.db, channel, id, content).await? {
        return Err(ApiError::NotFound);
    }
    let message = fetch(&state, channel, user.id, id).await?;
    // `me` is specific to the editor and the nonce to the first send: neither is broadcast.
    let mut shared = serde_json::to_value(&message)?;
    if let Some(fields) = shared.as_object_mut() {
        fields.remove("reactions");
        fields.remove("nonce");
    }
    events::channel(&state, &a, "MESSAGE_UPDATE", &shared).await;
    Ok(Json(message))
}

pub async fn delete(
    State(state): State<AppState>,
    user: AuthUser,
    Path((channel, id)): Path<(i64, i64)>,
) -> ApiResult<StatusCode> {
    let a = access::channel(&state, user.id, channel).await?;
    let author = messages::live_author(&state.db, channel, id).await?.ok_or(ApiError::NotFound)?;
    if author != Some(user.id) {
        a.require(P::MANAGE_MESSAGES)?;
    }
    messages::soft_delete(&state.db, channel, id).await?;
    let data = json!({ "channel_id": Id(channel), "id": Id(id) });
    events::channel(&state, &a, "MESSAGE_DELETE", &data).await;
    Ok(StatusCode::NO_CONTENT)
}

pub async fn ack(
    State(state): State<AppState>,
    user: AuthUser,
    Path((channel, id)): Path<(i64, i64)>,
) -> ApiResult<StatusCode> {
    access::channel(&state, user.id, channel).await?.require(P::READ_HISTORY)?;
    messages::ack(&state.db, user.id, channel, id).await?;
    Ok(StatusCode::NO_CONTENT)
}

/// Only sequences in the Unicode emoji list.
fn check_emoji(e: &str) -> ApiResult<()> {
    if emojis::get(e).is_some() { Ok(()) } else { Err(ApiError::BadRequest("not an emoji")) }
}

pub async fn react(
    State(state): State<AppState>,
    user: AuthUser,
    Path((channel, id, emoji)): Path<(i64, i64, String)>,
) -> ApiResult<StatusCode> {
    check_emoji(&emoji)?;
    let a = access::channel(&state, user.id, channel).await?;
    a.require(P::ADD_REACTIONS | P::READ_HISTORY)?;
    match messages::react(&state.db, channel, id, user.id, &emoji).await? {
        React::Added => {
            let data = json!({ "channel_id": Id(channel), "message_id": Id(id), "user_id": Id(user.id), "emoji": emoji });
            events::channel(&state, &a, "REACTION_ADD", &data).await;
        }
        React::Unchanged => {}
        React::TooMany => return Err(ApiError::Forbidden("too many different reactions")),
        React::NoMessage => return Err(ApiError::NotFound),
    }
    Ok(StatusCode::NO_CONTENT)
}

pub async fn unreact(
    State(state): State<AppState>,
    user: AuthUser,
    Path((channel, id, emoji)): Path<(i64, i64, String)>,
) -> ApiResult<StatusCode> {
    check_emoji(&emoji)?;
    let a = access::channel(&state, user.id, channel).await?;
    if messages::unreact(&state.db, channel, id, user.id, &emoji).await? {
        let data = json!({ "channel_id": Id(channel), "message_id": Id(id), "user_id": Id(user.id), "emoji": emoji });
        events::channel(&state, &a, "REACTION_REMOVE", &data).await;
    }
    Ok(StatusCode::NO_CONTENT)
}

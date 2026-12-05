mod attachments;
mod auth;
mod channels;
mod guilds;
mod messages;
mod roles;
mod social;

use crate::{AppState, error::{ApiError, ApiResult}};
use axum::{
    Router,
    extract::DefaultBodyLimit,
    http::{StatusCode, header},
    routing::{delete, get, patch, post, put},
};
use std::time::Duration;
use tower_http::{
    sensitive_headers::SetSensitiveHeadersLayer, timeout::TimeoutLayer, trace::TraceLayer,
};

/// Length in characters, after trimming.
fn text<'a>(value: &'a str, min: usize, max: usize, what: &'static str) -> ApiResult<&'a str> {
    let v = value.trim();
    let n = v.chars().count();
    if n < min || n > max || v.contains('\0') {
        return Err(ApiError::BadRequest(what));
    }
    Ok(v)
}

pub fn router(state: AppState) -> Router {
    let api = Router::new()
        .route("/health", get(|| async { "ok" }))
        // auth
        .route("/auth/register", post(auth::register))
        .route("/auth/login", post(auth::login))
        .route("/auth/refresh", post(auth::refresh))
        .route("/auth/logout", post(auth::logout))
        // users, friends, blocks, DMs
        .route("/users/@me", get(auth::me))
        .route("/users/@me/settings", put(auth::settings))
        .route("/users/by-name/{username}", get(social::lookup))
        .route("/users/@me/relationships", get(social::relationships))
        .route("/users/@me/friends/{user}", put(social::befriend).delete(social::unfriend))
        .route("/users/@me/blocks/{user}", put(social::block).delete(social::unblock))
        .route("/users/@me/dms", get(social::list_dms).post(social::open_dm))
        .route("/users/@me/group-dms", post(social::create_group))
        .route("/channels/{channel}/recipients/@me", delete(social::leave_group))
        // servers, members, invites, bans
        .route("/servers", get(guilds::list).post(guilds::create))
        .route("/servers/{server}", get(guilds::detail).delete(guilds::delete))
        .route("/servers/{server}/members", get(guilds::members))
        .route("/servers/{server}/members/{user}", delete(guilds::remove_member))
        .route("/servers/{server}/bans/{user}", put(guilds::ban).delete(guilds::unban))
        .route("/servers/{server}/invites", post(guilds::create_invite))
        .route("/invites/{code}/join", post(guilds::join))
        // roles and overwrites
        .route("/servers/{server}/roles", post(roles::create))
        .route("/servers/{server}/roles/{role}", patch(roles::update).delete(roles::delete))
        .route("/servers/{server}/members/{user}/roles/{role}", put(roles::assign).delete(roles::unassign))
        .route("/channels/{channel}/overwrites/{target}", put(roles::put_overwrite).delete(roles::delete_overwrite))
        // channels, messages, reactions
        .route("/servers/{server}/channels", post(channels::create))
        .route("/channels/{channel}", patch(channels::update).delete(channels::delete))
        .route("/channels/{channel}/messages", get(messages::list).post(messages::create))
        .route("/channels/{channel}/messages/{message}", patch(messages::edit).delete(messages::delete))
        .route("/channels/{channel}/messages/{message}/ack", put(messages::ack))
        .route("/channels/{channel}/messages/{message}/reactions/{emoji}/@me", put(messages::react).delete(messages::unreact))
        .route("/attachments/{attachment}", get(attachments::download))
        .layer(DefaultBodyLimit::max(64 * 1024))
        .layer(TimeoutLayer::with_status_code(StatusCode::REQUEST_TIMEOUT, Duration::from_secs(15)));

    // Uploads get their own size limit and a longer deadline.
    let max = usize::try_from(state.config.max_upload_bytes).unwrap_or(usize::MAX);
    let uploads = Router::new()
        .route("/channels/{channel}/attachments", post(attachments::upload))
        .layer(DefaultBodyLimit::max(max.saturating_add(64 * 1024)))
        .layer(TimeoutLayer::with_status_code(StatusCode::REQUEST_TIMEOUT, Duration::from_secs(300)));

    Router::new()
        .nest("/api/v1", api.merge(uploads))
        .layer(TraceLayer::new_for_http())
        .layer(SetSensitiveHeadersLayer::new([header::AUTHORIZATION, header::COOKIE, header::SET_COOKIE]))
        .with_state(state)
}

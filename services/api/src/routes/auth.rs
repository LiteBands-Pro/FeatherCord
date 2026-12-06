use crate::{AppState, error::{ApiError, ApiResult}, events, extract::{AuthUser, ClientIp, limit}};
use axum::{Json, extract::State, http::{HeaderMap, StatusCode, header}};
use axum_extra::extract::cookie::{Cookie, CookieJar, SameSite};
use relay_auth::{TokenKind, token_digest};
use relay_db::{presence, users::{self, NewRefresh, Rotation}};
use relay_protocol::{Id, dto};
use secrecy::SecretString;

const COOKIE: &str = "relay_refresh";
const COOKIE_PATH: &str = "/api/v1/auth";

fn cookie(state: &AppState, value: String, max_age: u64) -> Cookie<'static> {
    Cookie::build((COOKIE, value))
        .path(COOKIE_PATH)
        .http_only(true)
        .secure(state.config.cookie_secure)
        .same_site(SameSite::Strict)
        .max_age(time::Duration::seconds(max_age as i64))
        .build()
}

fn user_agent(h: &HeaderMap) -> Option<String> {
    h.get(header::USER_AGENT)?.to_str().ok().map(|s| s.chars().take(512).collect())
}

fn check_password(p: &str) -> ApiResult<()> {
    if (10..=128).contains(&p.chars().count()) {
        Ok(())
    } else {
        Err(ApiError::BadRequest("password must be 10 to 128 characters"))
    }
}

struct Issued {
    access: String,
    refresh: String,
    jti: i64,
}

fn issue(state: &AppState, user: i64, family: i64) -> ApiResult<Issued> {
    let jti = state.ids.next_id().0;
    Ok(Issued {
        access: state.keys.issue(TokenKind::Access, user, family, state.ids.next_id().0)?,
        refresh: state.keys.issue(TokenKind::Refresh, user, family, jti)?,
        jti,
    })
}

async fn respond(state: &AppState, user: i64, t: Issued, jar: CookieJar) -> ApiResult<(CookieJar, Json<dto::Session>)> {
    let me = users::me(&state.db, user).await?.ok_or(ApiError::Unauthorized)?;
    let jar = jar.add(cookie(state, t.refresh, TokenKind::Refresh.ttl().as_secs()));
    let session = dto::Session {
        access_token: t.access,
        expires_in: TokenKind::Access.ttl().as_secs(),
        user: me,
    };
    Ok((jar, Json(session)))
}

async fn start_session(
    state: &AppState,
    user: i64,
    headers: &HeaderMap,
    jar: CookieJar,
) -> ApiResult<(CookieJar, Json<dto::Session>)> {
    let family = state.ids.next_id().0;
    let t = issue(state, user, family)?;
    let agent = user_agent(headers);
    users::insert_refresh(&state.db, NewRefresh {
        jti: t.jti,
        user_id: user,
        family_id: family,
        digest: &token_digest(&t.refresh),
        user_agent: agent.as_deref(),
        ttl_secs: TokenKind::Refresh.ttl().as_secs() as i64,
    })
    .await?;
    respond(state, user, t, jar).await
}

pub async fn register(
    State(state): State<AppState>,
    ClientIp(ip): ClientIp,
    jar: CookieJar,
    headers: HeaderMap,
    Json(body): Json<dto::Register>,
) -> ApiResult<(StatusCode, CookieJar, Json<dto::Session>)> {
    limit(&state, &format!("register:{ip}"), 5, 60_000).await?;
    let username = body.username.trim().to_ascii_lowercase();
    if !(2..=32).contains(&username.len())
        || !username.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_' || b == b'.')
    {
        return Err(ApiError::BadRequest("username: 2-32 of a-z, 0-9, _ or ."));
    }
    let email = body.email.trim().to_ascii_lowercase();
    let valid = email.len() <= 254
        && !email.contains(char::is_whitespace)
        && email.split_once('@').is_some_and(|(a, b)| !a.is_empty() && b.contains('.') && !b.contains('@'));
    if !valid {
        return Err(ApiError::BadRequest("invalid email"));
    }
    check_password(&body.password)?;
    let hash = state.passwords.hash(SecretString::from(body.password)).await?;
    let id = state.ids.next_id();
    users::create(&state.db, id, &username, &email, &hash)
        .await
        .map_err(|e| match ApiError::from(e) {
            ApiError::Conflict(_) => ApiError::Conflict("username or email is taken"),
            other => other,
        })?;
    let (jar, session) = start_session(&state, id.0, &headers, jar).await?;
    Ok((StatusCode::CREATED, jar, session))
}

pub async fn login(
    State(state): State<AppState>,
    ClientIp(ip): ClientIp,
    jar: CookieJar,
    headers: HeaderMap,
    Json(body): Json<dto::Login>,
) -> ApiResult<(CookieJar, Json<dto::Session>)> {
    let email = body.email.trim().to_ascii_lowercase();
    if email.len() > 254 || body.password.len() > 512 {
        return Err(ApiError::Unauthorized);
    }
    limit(&state, &format!("login-ip:{ip}"), 20, 60_000).await?;
    // Keyed on address and account together, so a stranger cannot lock someone out.
    limit(&state, &format!("login:{ip}:{email}"), 8, 15 * 60_000).await?;
    let found = users::credentials_by_email(&state.db, &email).await?;
    let (id, hash) = match found {
        Some(c) if !c.disabled => (Some(c.id), Some(c.password_hash)),
        _ => (None, None),
    };
    let ok = state.passwords.verify(SecretString::from(body.password), hash).await?;
    match id {
        Some(id) if ok => start_session(&state, id, &headers, jar).await,
        _ => Err(ApiError::Unauthorized),
    }
}

/// Blocks the session's access tokens and disconnects its gateway connections.
async fn end_session(state: &AppState, user: i64, sid: i64) -> ApiResult<()> {
    state.cache.revoke_session(sid, TokenKind::Access.ttl().as_secs() + 10).await?;
    events::users(state, &[user], "SESSION_REVOKE", &serde_json::json!({ "sid": Id(sid) })).await;
    Ok(())
}

pub async fn refresh(
    State(state): State<AppState>,
    ClientIp(ip): ClientIp,
    jar: CookieJar,
    headers: HeaderMap,
) -> ApiResult<(CookieJar, Json<dto::Session>)> {
    limit(&state, &format!("refresh:{ip}"), 30, 60_000).await?;
    let old = jar.get(COOKIE).map(|c| c.value().to_owned()).ok_or(ApiError::Unauthorized)?;
    let claims = state.keys.verify(TokenKind::Refresh, &old).map_err(|_| ApiError::Unauthorized)?;
    let t = issue(&state, claims.sub, claims.sid)?;
    let agent = user_agent(&headers);
    let next = NewRefresh {
        jti: t.jti,
        user_id: claims.sub,
        family_id: claims.sid,
        digest: &token_digest(&t.refresh),
        user_agent: agent.as_deref(),
        ttl_secs: TokenKind::Refresh.ttl().as_secs() as i64,
    };
    match users::rotate_refresh(&state.db, &token_digest(&old), next).await? {
        Rotation::Rotated => respond(&state, claims.sub, t, jar).await,
        Rotation::Reused => {
            tracing::warn!(user = claims.sub, session = claims.sid, "refresh token reuse");
            end_session(&state, claims.sub, claims.sid).await?;
            Err(ApiError::Unauthorized)
        }
        Rotation::Invalid => Err(ApiError::Unauthorized),
    }
}

pub async fn logout(State(state): State<AppState>, jar: CookieJar) -> ApiResult<(CookieJar, StatusCode)> {
    if let Some(c) = jar.get(COOKIE)
        && let Ok(claims) = state.keys.verify(TokenKind::Refresh, c.value())
    {
        users::revoke_family(&state.db, claims.sid).await?;
        end_session(&state, claims.sub, claims.sid).await?;
    }
    Ok((jar.add(cookie(&state, String::new(), 0)), StatusCode::NO_CONTENT))
}

pub async fn me(State(state): State<AppState>, user: AuthUser) -> ApiResult<Json<dto::SelfUser>> {
    Ok(Json(users::me(&state.db, user.id).await?.ok_or(ApiError::Unauthorized)?))
}

pub async fn settings(
    State(state): State<AppState>,
    user: AuthUser,
    Json(mut s): Json<dto::Settings>,
) -> ApiResult<StatusCode> {
    if let Some(c) = &s.custom_status {
        s.custom_status = Some(super::text(c, 0, 128, "status is too long")?.to_owned()).filter(|c| !c.is_empty());
    }
    // Allowed values are enforced by CHECK constraints and surface as 400.
    let before = users::me(&state.db, user.id).await?.ok_or(ApiError::Unauthorized)?.settings;
    users::update_settings(&state.db, user.id, &s).await?;
    events::users(&state, &[user.id], "SETTINGS_UPDATE", &s).await;
    if before.preferred_status != s.preferred_status
        && let Err(error) = presence::announce(&state.db, &state.cache, user.id).await
    {
        tracing::warn!(%error, "presence not announced");
    }
    Ok(StatusCode::NO_CONTENT)
}

use crate::{AppState, error::{ApiError, ApiResult}};
use axum::{
    extract::{ConnectInfo, FromRequestParts},
    http::{header, request::Parts},
};
use relay_auth::TokenKind;
use std::{convert::Infallible, net::SocketAddr};

pub struct AuthUser {
    pub id: i64,
}

pub async fn limit(state: &AppState, key: &str, max: u32, window_ms: u64) -> ApiResult<()> {
    match state.cache.rate_limit(key, max, window_ms).await? {
        0 => Ok(()),
        retry_after_ms => Err(ApiError::RateLimited { retry_after_ms }),
    }
}

impl FromRequestParts<AppState> for AuthUser {
    type Rejection = ApiError;

    async fn from_request_parts(parts: &mut Parts, state: &AppState) -> ApiResult<Self> {
        let token = parts
            .headers
            .get(header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.strip_prefix("Bearer "))
            .ok_or(ApiError::Unauthorized)?;
        let claims = state.keys.verify(TokenKind::Access, token).map_err(|_| ApiError::Unauthorized)?;
        // Fails closed: if Redis is unreachable the request errors.
        if state.cache.is_revoked(claims.sid).await? {
            return Err(ApiError::Unauthorized);
        }
        limit(state, &format!("user:{}", claims.sub), 100, 10_000).await?;
        Ok(Self { id: claims.sub })
    }
}

pub struct ClientIp(pub String);

impl FromRequestParts<AppState> for ClientIp {
    type Rejection = Infallible;

    async fn from_request_parts(parts: &mut Parts, state: &AppState) -> Result<Self, Infallible> {
        let forwarded = state
            .config
            .trust_proxy
            .then(|| parts.headers.get_all("x-forwarded-for").iter().next_back())
            .flatten()
            .and_then(|v| v.to_str().ok())
            // The right-most entry is the one our own proxy appended.
            .and_then(|v| v.rsplit(',').next())
            .map(|v| v.trim().to_owned());
        Ok(Self(forwarded.unwrap_or_else(|| {
            parts
                .extensions
                .get::<ConnectInfo<SocketAddr>>()
                .map_or_else(|| "unknown".into(), |c| c.0.ip().to_string())
        })))
    }
}

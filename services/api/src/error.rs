use axum::{
    Json,
    http::{StatusCode, header},
    response::{IntoResponse, Response},
};

#[derive(Debug)]
pub enum ApiError {
    BadRequest(&'static str),
    Unauthorized,
    Forbidden(&'static str),
    NotFound,
    Conflict(&'static str),
    TooLarge,
    RateLimited { retry_after_ms: u64 },
    Internal(anyhow::Error),
}

pub type ApiResult<T> = Result<T, ApiError>;

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        use ApiError as E;
        let (status, code, message) = match &self {
            E::BadRequest(m) => (StatusCode::BAD_REQUEST, "bad_request", *m),
            E::Unauthorized => (StatusCode::UNAUTHORIZED, "unauthorized", "authentication required"),
            E::Forbidden(m) => (StatusCode::FORBIDDEN, "forbidden", *m),
            E::NotFound => (StatusCode::NOT_FOUND, "not_found", "not found"),
            E::Conflict(m) => (StatusCode::CONFLICT, "conflict", *m),
            E::TooLarge => (StatusCode::PAYLOAD_TOO_LARGE, "too_large", "payload too large"),
            E::RateLimited { .. } => (StatusCode::TOO_MANY_REQUESTS, "rate_limited", "slow down"),
            E::Internal(e) => {
                tracing::error!(error = ?e, "internal error");
                (StatusCode::INTERNAL_SERVER_ERROR, "internal", "internal error")
            }
        };
        let body = Json(serde_json::json!({ "error": { "code": code, "message": message } }));
        let mut res = (status, body).into_response();
        if let E::RateLimited { retry_after_ms } = self {
            res.headers_mut().insert(header::RETRY_AFTER, retry_after_ms.div_ceil(1000).into());
        }
        res
    }
}

impl From<sqlx::Error> for ApiError {
    fn from(e: sqlx::Error) -> Self {
        use sqlx::error::ErrorKind as K;
        match e.as_database_error().map(|d| d.kind()) {
            Some(K::UniqueViolation) => Self::Conflict("already exists"),
            Some(K::ForeignKeyViolation) => Self::Conflict("referenced object is missing or in use"),
            Some(K::CheckViolation) => Self::BadRequest("value out of range"),
            _ => Self::Internal(e.into()),
        }
    }
}

macro_rules! internal {
    ($($t:ty),*) => {$(
        impl From<$t> for ApiError {
            fn from(e: $t) -> Self { Self::Internal(e.into()) }
        }
    )*};
}
internal!(anyhow::Error, fred::error::Error, object_store::Error, serde_json::Error);

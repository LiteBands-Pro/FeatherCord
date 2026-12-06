//! Uploads are streamed to object storage in 5 MiB parts, so RAM per upload stays flat.
use crate::access::Require as _;
use crate::{AppState, access, error::{ApiError, ApiResult}, extract::{AuthUser, limit}};
use axum::{
    Json,
    body::Body,
    extract::{Multipart, Path, State, multipart::{Field, MultipartError}},
    http::{StatusCode, header},
    response::{IntoResponse, Response},
};
use object_store::{ObjectStoreExt, WriteMultipart, path::Path as Key};
use relay_db::attachments::{self, NewAttachment};
use relay_protocol::{Id, Permissions as P, dto};
use sha2::{Digest, Sha256};
use std::time::Duration;

const PART: usize = 5 * 1024 * 1024;
/// Enough leading bytes to identify an image and read its dimensions.
const HEAD: usize = 64 * 1024;
/// A client that sends nothing for this long loses its upload slot.
const IDLE: Duration = Duration::from_secs(30);

async fn within<T>(f: impl Future<Output = Result<T, MultipartError>>) -> ApiResult<T> {
    tokio::time::timeout(IDLE, f)
        .await
        .map_err(|_| ApiError::BadRequest("upload stalled"))?
        .map_err(multipart_error)
}

fn multipart_error(e: MultipartError) -> ApiError {
    if e.status() == StatusCode::PAYLOAD_TOO_LARGE {
        ApiError::TooLarge
    } else {
        ApiError::BadRequest("malformed upload")
    }
}

fn clean_name(raw: &str) -> String {
    let base = raw.rsplit(['/', '\\']).next().unwrap_or_default();
    let name: String = base.chars().filter(|c| !c.is_control()).take(255).collect();
    match name.trim() {
        "" | "." | ".." => "file".into(),
        n => n.into(),
    }
}

/// Only raster types recognised from their own bytes may be displayed inline.
/// Whatever the client claimed is ignored.
fn sniff(head: &[u8]) -> (&'static str, Option<(i32, i32)>) {
    use imagesize::ImageType as T;
    let mime = match imagesize::image_type(head) {
        Ok(T::Png) => "image/png",
        Ok(T::Jpeg) => "image/jpeg",
        Ok(T::Gif) => "image/gif",
        Ok(T::Webp) => "image/webp",
        _ => return ("application/octet-stream", None),
    };
    let size = imagesize::blob_size(head)
        .ok()
        .and_then(|s| Some((i32::try_from(s.width).ok()?, i32::try_from(s.height).ok()?)))
        .filter(|(w, h)| *w > 0 && *h > 0);
    (mime, size)
}

struct Written {
    size: u64,
    sha256: [u8; 32],
    head: Vec<u8>,
}

async fn pump(field: &mut Field<'_>, writer: &mut WriteMultipart, max: u64) -> ApiResult<Written> {
    let (mut size, mut hash, mut head) = (0u64, Sha256::new(), Vec::new());
    while let Some(chunk) = within(field.chunk()).await? {
        size += chunk.len() as u64;
        if size > max {
            return Err(ApiError::TooLarge);
        }
        hash.update(&chunk);
        let want = HEAD.saturating_sub(head.len()).min(chunk.len());
        head.extend_from_slice(&chunk[..want]);
        writer.wait_for_capacity(2).await?;
        writer.put(chunk);
    }
    if size == 0 {
        return Err(ApiError::BadRequest("file is empty"));
    }
    Ok(Written { size, sha256: hash.finalize().into(), head })
}

pub async fn upload(
    State(state): State<AppState>,
    user: AuthUser,
    Path(channel): Path<i64>,
    mut form: Multipart,
) -> ApiResult<(StatusCode, Json<dto::Attachment>)> {
    let a = access::channel(&state, user.id, channel).await?;
    a.require(P::SEND_MESSAGES | P::ATTACH_FILES)?;
    limit(&state, &format!("upload:{}", user.id), 20, 60_000).await?;
    let _slot = state.uploads.acquire(user.id).ok_or(ApiError::RateLimited { retry_after_ms: 2_000 })?;
    let used = u64::try_from(attachments::used_bytes(&state.db, user.id).await?).unwrap_or(0);
    let room = state.config.user_storage_bytes.saturating_sub(used);
    if room == 0 {
        return Err(ApiError::Forbidden("storage quota reached"));
    }
    let mut field = loop {
        match within(form.next_field()).await? {
            Some(f) if f.name() == Some("file") => break f,
            Some(_) => continue,
            None => return Err(ApiError::BadRequest("missing `file` field")),
        }
    };
    let filename = clean_name(field.file_name().unwrap_or_default());
    let id = state.ids.next_id();
    // The user's filename never becomes part of a storage path.
    let key: Key = state.store_prefix.clone().join(channel.to_string()).join(id.to_string());
    attachments::expect_upload(&state.db, key.as_ref()).await?;
    let upload = state.store.put_multipart(&key).await?;
    let mut writer = WriteMultipart::new_with_chunk_size(upload, PART);
    let written = match pump(&mut field, &mut writer, state.config.max_upload_bytes.min(room)).await {
        Ok(w) => w,
        Err(e) => {
            if let Err(error) = writer.abort().await {
                tracing::warn!(%error, "could not abort upload");
            }
            return Err(e);
        }
    };
    writer.finish().await?;
    let (content_type, dims) = sniff(&written.head);
    let row = NewAttachment {
        id,
        channel,
        uploader: user.id,
        object_key: key.as_ref(),
        filename: &filename,
        content_type,
        size: written.size as i64,
        sha256: &written.sha256,
        width: dims.map(|d| d.0),
        height: dims.map(|d| d.1),
    };
    // On failure the pending deletion recorded above reclaims the object.
    attachments::insert(&state.db, row).await?;
    Ok((StatusCode::CREATED, Json(dto::Attachment {
        id: Id(id.0),
        filename,
        content_type: content_type.into(),
        size_bytes: written.size as i64,
        width: dims.map(|d| d.0),
        height: dims.map(|d| d.1),
    })))
}

fn percent_encode(s: &str) -> String {
    s.bytes()
        .map(|b| {
            if b.is_ascii_alphanumeric() || b"-._".contains(&b) {
                char::from(b).to_string()
            } else {
                format!("%{b:02X}")
            }
        })
        .collect()
}

pub async fn download(State(state): State<AppState>, user: AuthUser, Path(id): Path<i64>) -> ApiResult<Response> {
    let file = attachments::get(&state.db, id).await?.ok_or(ApiError::NotFound)?;
    let a = access::channel(&state, user.id, file.channel_id).await?;
    a.require(P::READ_HISTORY)?;
    if file.message_id.is_none() && file.uploader_id != Some(user.id) {
        return Err(ApiError::NotFound);
    }
    let data = state.store.get(&Key::parse(&file.object_key).map_err(anyhow::Error::from)?).await?;
    let mode = if file.content_type.starts_with("image/") { "inline" } else { "attachment" };
    let headers = [
        (header::CONTENT_TYPE, file.content_type),
        (header::CONTENT_LENGTH, file.size_bytes.to_string()),
        (header::CONTENT_DISPOSITION, format!("{mode}; filename*=UTF-8''{}", percent_encode(&file.filename))),
        (header::X_CONTENT_TYPE_OPTIONS, "nosniff".into()),
        (header::CONTENT_SECURITY_POLICY, "default-src 'none'; sandbox".into()),
        (header::CACHE_CONTROL, "private, max-age=86400".into()),
    ];
    Ok((headers, Body::from_stream(data.into_stream())).into_response())
}

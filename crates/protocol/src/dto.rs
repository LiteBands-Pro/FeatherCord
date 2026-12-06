//! REST request and response bodies. Creation time is encoded in each `Id`.
use crate::Id;
use serde::{Deserialize, Serialize};

pub mod channel_kind {
    pub const TEXT: i16 = 0;
    pub const VOICE: i16 = 1;
    pub const CATEGORY: i16 = 2;
    pub const DM: i16 = 3;
    pub const GROUP_DM: i16 = 4;
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Register {
    pub username: String,
    pub email: String,
    pub password: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Login {
    pub email: String,
    pub password: String,
}

/// The refresh token travels only in an `HttpOnly` cookie, never in a body.
#[derive(Debug, Serialize, Deserialize)]
pub struct Session {
    pub access_token: String,
    pub expires_in: u64,
    pub user: SelfUser,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct User {
    pub id: Id,
    pub username: String,
    pub display_name: Option<String>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct SelfUser {
    #[serde(flatten)]
    pub user: User,
    pub email: String,
    pub settings: Settings,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Settings {
    pub theme: String,
    pub layout: String,
    pub preferred_status: i16,
    pub custom_status: Option<String>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct CreateServer {
    pub name: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Server {
    pub id: Id,
    pub owner_id: Id,
    pub name: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct ServerDetail {
    #[serde(flatten)]
    pub server: Server,
    pub channels: Vec<Channel>,
    pub roles: Vec<Role>,
    /// The caller's server-level permission bits.
    pub permissions: i64,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct CreateChannel {
    pub name: String,
    pub kind: i16,
    pub parent_id: Option<Id>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct UpdateChannel {
    pub name: Option<String>,
    pub topic: Option<String>,
    pub slowmode_sec: Option<i32>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Channel {
    pub id: Id,
    pub server_id: Option<Id>,
    pub parent_id: Option<Id>,
    pub kind: i16,
    pub name: Option<String>,
    pub topic: Option<String>,
    pub position: i32,
    pub slowmode_sec: i32,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct DmChannel {
    pub id: Id,
    pub kind: i16,
    pub name: Option<String>,
    pub recipients: Vec<User>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct OpenDm {
    pub recipient_id: Id,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct CreateGroupDm {
    pub recipient_ids: Vec<Id>,
    pub name: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Role {
    pub id: Id,
    pub server_id: Id,
    pub name: String,
    pub color: Option<i32>,
    pub position: i32,
    pub permissions: i64,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct CreateRole {
    pub name: String,
    pub color: Option<i32>,
    pub permissions: i64,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct UpdateRole {
    pub name: Option<String>,
    pub color: Option<i32>,
    pub permissions: Option<i64>,
    pub position: Option<i32>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct PutOverwrite {
    /// `"role"` or `"member"`.
    pub kind: String,
    pub allow: i64,
    pub deny: i64,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Member {
    pub user: User,
    pub nickname: Option<String>,
    pub role_ids: Vec<Id>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct CreateInvite {
    pub max_uses: Option<i32>,
    pub expires_in_sec: Option<i64>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Invite {
    pub code: String,
    pub server_id: Id,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct BanRequest {
    pub reason: Option<String>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct CreateMessage {
    #[serde(default)]
    pub content: String,
    pub reply_to_id: Option<Id>,
    pub nonce: Option<String>,
    #[serde(default)]
    pub attachment_ids: Vec<Id>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct EditMessage {
    pub content: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Message {
    pub id: Id,
    pub channel_id: Id,
    pub author_id: Option<Id>,
    pub reply_to_id: Option<Id>,
    pub content: String,
    pub nonce: Option<String>,
    pub edited_at_ms: Option<i64>,
    pub deleted: bool,
    pub attachments: Vec<Attachment>,
    /// Absent from `MESSAGE_UPDATE` events, which leave reactions unchanged.
    #[serde(default)]
    pub reactions: Vec<ReactionCount>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Attachment {
    pub id: Id,
    pub filename: String,
    pub content_type: String,
    pub size_bytes: i64,
    pub width: Option<i32>,
    pub height: Option<i32>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReactionCount {
    pub emoji: String,
    pub count: i64,
    pub me: bool,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Relationship {
    pub user: User,
    /// `"friend"`, `"incoming"`, `"outgoing"` or `"blocked"`.
    pub kind: String,
}

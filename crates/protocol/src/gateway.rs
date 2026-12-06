//! WebSocket frames: JSON text, `{"op": NAME, "d": payload}`.
//!
//! Flow: server `HELLO` -> client `IDENTIFY` -> server `READY`, then `DISPATCH` events.
//! The client sends `HEARTBEAT` every `heartbeat_interval_ms`. There is no resume:
//! after any disconnect it identifies again and refetches what it displays over REST.
use crate::{Id, dto};
use serde::{Deserialize, Serialize};

/// What other people see.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Status {
    Online,
    Idle,
    Dnd,
    Offline,
}

/// What a user can choose.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ChosenStatus {
    Online,
    Idle,
    Dnd,
    Invisible,
}

impl ChosenStatus {
    /// Value of `user_settings.preferred_status`.
    pub const fn code(self) -> i16 {
        self as i16
    }

    pub const fn visible(code: i16) -> Status {
        match code {
            0 => Status::Online,
            1 => Status::Idle,
            2 => Status::Dnd,
            _ => Status::Offline,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Presence {
    pub user_id: Id,
    pub status: Status,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "op", content = "d", rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ClientFrame {
    Identify { token: String },
    Heartbeat,
    PresenceUpdate { status: ChosenStatus },
    Typing { channel_id: Id },
    /// Ask for the people currently on screen, at most 100 at a time.
    RequestPresence { user_ids: Vec<Id> },
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Ready {
    pub user: dto::SelfUser,
    pub servers: Vec<dto::Server>,
    pub dms: Vec<dto::DmChannel>,
    /// Friends and direct-message partners.
    pub presences: Vec<Presence>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "op", content = "d", rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ServerFrame {
    Hello { heartbeat_interval_ms: u64 },
    Ready(Box<Ready>),
    HeartbeatAck,
    Presences(Vec<Presence>),
    Dispatch { t: String, d: serde_json::Value },
}

/// Application close codes.
pub mod close {
    /// Events may have been missed: reconnect and refetch.
    pub const RESYNC: u16 = 4000;
    pub const BAD_FRAME: u16 = 4001;
    pub const NOT_IDENTIFIED: u16 = 4003;
    /// Token rejected or session revoked: refresh or sign in again.
    pub const AUTH_FAILED: u16 = 4004;
    pub const ALREADY_IDENTIFIED: u16 = 4005;
    pub const RATE_LIMITED: u16 = 4008;
    pub const HEARTBEAT_TIMEOUT: u16 = 4009;
    pub const TOO_MANY_SESSIONS: u16 = 4010;
}

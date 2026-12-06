//! Publishes domain events for the gateway to fan out. See `relay_db::events`.
use crate::{AppState, access::ChannelAccess};
use relay_db::events::{guild_topic, publish, user_topic};
use serde::Serialize;

/// To every member of a server.
pub async fn guild(state: &AppState, server: i64, name: &str, data: &impl Serialize) {
    publish(&state.cache, guild_topic(server), name, None, data).await;
}

/// To the members of a server who can see `channel`.
pub async fn guild_channel(state: &AppState, server: i64, channel: i64, name: &str, data: &impl Serialize) {
    publish(&state.cache, guild_topic(server), name, Some(channel), data).await;
}

pub async fn users(state: &AppState, ids: &[i64], name: &str, data: &impl Serialize) {
    for &id in ids {
        publish(&state.cache, user_topic(id), name, None, data).await;
    }
}

/// An event inside a channel, whether it belongs to a server or is a direct message.
pub async fn channel(state: &AppState, a: &ChannelAccess, name: &str, data: &impl Serialize) {
    match a.channel.server_id {
        Some(s) => guild_channel(state, s.0, a.channel.id.0, name, data).await,
        None => users(state, &a.recipients, name, data).await,
    }
}

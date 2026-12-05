//! Publishes domain events to Redis. The gateway (Milestone 3) subscribes and fans out.
//! Topics: `guild:{id}` and `user:{id}`. Envelope: `{"t": NAME, "d": payload}`.
//! Delivery is best effort; clients resynchronise over REST after reconnecting.
use crate::{AppState, access::ChannelAccess};
use serde::Serialize;

async fn send(state: &AppState, topic: String, name: &str, data: &impl Serialize) {
    let payload = serde_json::json!({ "t": name, "d": data }).to_string();
    if let Err(error) = state.cache.publish(&topic, payload).await {
        tracing::warn!(%error, %topic, name, "event not published");
    }
}

pub async fn guild(state: &AppState, server: i64, name: &str, data: &impl Serialize) {
    send(state, format!("guild:{server}"), name, data).await;
}

pub async fn users(state: &AppState, ids: &[i64], name: &str, data: &impl Serialize) {
    for id in ids {
        send(state, format!("user:{id}"), name, data).await;
    }
}

/// Guild channels publish to the guild (the gateway filters by VIEW_CHANNEL); DMs to each recipient.
pub async fn channel(state: &AppState, a: &ChannelAccess, name: &str, data: &impl Serialize) {
    match a.channel.server_id {
        Some(s) => guild(state, s.0, name, data).await,
        None => users(state, &a.recipients, name, data).await,
    }
}

//! Domain events on Redis pub/sub. Topics: `guild:{id}` and `user:{id}`.
//! Envelope: `{"t": NAME, "c": channel id or absent, "d": payload}`.
//! When `c` is present the gateway delivers only to members who can see that channel.
use crate::cache::Cache;
use relay_protocol::Id;
use serde::Serialize;

#[derive(Serialize)]
struct Envelope<'a, T> {
    t: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    c: Option<Id>,
    d: &'a T,
}

/// Best effort: a failure is logged, and clients resynchronise over REST.
pub async fn publish(cache: &Cache, topic: String, name: &str, channel: Option<i64>, data: &impl Serialize) {
    let envelope = Envelope { t: name, c: channel.map(Id), d: data };
    let sent = match serde_json::to_string(&envelope) {
        Ok(payload) => cache.publish(&topic, payload).await.map_err(|e| e.to_string()),
        Err(e) => Err(e.to_string()),
    };
    if let Err(error) = sent {
        tracing::warn!(%error, %topic, name, "event not published");
    }
}

pub fn guild_topic(id: i64) -> String {
    format!("guild:{id}")
}

pub fn user_topic(id: i64) -> String {
    format!("user:{id}")
}

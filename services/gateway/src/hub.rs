//! Local subscription registry and event fan-out.
//!
//! One serialized frame is shared by every recipient (a reference-counted buffer).
//! Events are sharded by server (or user) so order is preserved while a permission
//! lookup in one server does not stall the others.
use relay_db::{Pool, access, events::{guild_topic, user_topic}, presence};
use relay_protocol::{Id, gateway::close};
use serde::Deserialize;
use serde_json::value::RawValue;
use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex, OnceLock, atomic::{AtomicU64, Ordering}},
    time::{Duration, Instant},
};
use fred::{clients::SubscriberClient, interfaces::{EventInterface, PubsubInterface}};
use tokio::sync::{broadcast::error::RecvError, mpsc::{self, error::TrySendError}};
use tokio_tungstenite::tungstenite::Utf8Bytes;
use tokio_util::sync::CancellationToken;

/// Frames waiting for a slow client before it is disconnected.
const QUEUE: usize = 512;
const RESYNC_BATCH: usize = 50;
const RESYNC_SPREAD: Duration = Duration::from_secs(5);
const SHARDS: usize = 8;
/// Upper bound on how stale a visibility decision can be if an invalidation is lost.
const VISIBILITY_TTL: Duration = Duration::from_secs(30);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Topic {
    Guild(i64),
    User(i64),
}

impl Topic {
    fn name(self) -> String {
        match self {
            Self::Guild(id) => guild_topic(id),
            Self::User(id) => user_topic(id),
        }
    }

    fn parse(s: &str) -> Option<Self> {
        let (kind, id) = s.split_once(':')?;
        let id = id.parse().ok()?;
        match kind {
            "guild" => Some(Self::Guild(id)),
            "user" => Some(Self::User(id)),
            _ => None,
        }
    }
}

/// The sending side of one identified connection.
pub struct Peer {
    pub id: u64,
    pub user: i64,
    pub sid: i64,
    queue: mpsc::Sender<Utf8Bytes>,
    closing: CancellationToken,
    reason: OnceLock<u16>,
}

impl Peer {
    pub fn send(&self, frame: Utf8Bytes) {
        if self.queue.try_send(frame).is_err() {
            self.kill(close::RATE_LIMITED);
        }
    }

    /// The first reason wins.
    pub fn kill(&self, code: u16) {
        let _ = self.reason.set(code);
        self.closing.cancel();
    }

    pub async fn killed(&self) -> u16 {
        self.closing.cancelled().await;
        self.reason.get().copied().unwrap_or(close::RESYNC)
    }
}

#[derive(Default)]
struct Registry {
    topics: HashMap<Topic, HashMap<u64, Arc<Peer>>>,
    peers: HashMap<u64, (Arc<Peer>, HashSet<Topic>)>,
    sessions: HashMap<i64, usize>,
}

pub struct Hub {
    registry: Mutex<Registry>,
    /// Serialises registry changes with the Redis (un)subscribe that mirrors them.
    subscriptions: tokio::sync::Mutex<()>,
    redis: SubscriberClient,
    next: AtomicU64,
}

#[derive(Deserialize)]
struct Envelope<'a> {
    t: &'a str,
    c: Option<Id>,
    #[serde(borrow)]
    d: &'a RawValue,
}

/// The few payload fields routing needs.
#[derive(Deserialize, Default)]
struct Fields {
    id: Option<Id>,
    user_id: Option<Id>,
    sid: Option<Id>,
}

struct Routed {
    topic: Topic,
    payload: String,
}

type Visibility = HashMap<i64, HashMap<i64, (Instant, HashMap<i64, bool>)>>;

impl Hub {
    pub fn start(db: Pool, redis: SubscriberClient, shutdown: CancellationToken) -> Arc<Self> {
        let hub = Arc::new(Self {
            registry: Mutex::default(),
            subscriptions: tokio::sync::Mutex::default(),
            redis,
            next: AtomicU64::new(1),
        });
        let shards: Vec<_> = (0..SHARDS)
            .map(|_| {
                let (tx, rx) = mpsc::channel::<Routed>(1024);
                tokio::spawn(hub.clone().shard(db.clone(), rx));
                tx
            })
            .collect();
        tokio::spawn(hub.clone().route(shards, shutdown));
        hub
    }

    async fn route(self: Arc<Self>, shards: Vec<mpsc::Sender<Routed>>, shutdown: CancellationToken) {
        let mut messages = self.redis.message_rx();
        let mut reconnects = self.redis.reconnect_rx();
        loop {
            let message = tokio::select! {
                () = shutdown.cancelled() => return,
                r = reconnects.recv() => {
                    if r.is_ok() {
                        tracing::warn!("redis reconnected; forcing clients to resynchronise");
                        self.resync_all();
                    }
                    continue;
                }
                m = messages.recv() => m,
            };
            let message = match message {
                Ok(m) => m,
                Err(RecvError::Lagged(lost)) => {
                    tracing::warn!(lost, "fell behind redis; forcing clients to resynchronise");
                    self.resync_all();
                    continue;
                }
                Err(RecvError::Closed) => return,
            };
            let Some(topic) = Topic::parse(&message.channel) else { continue };
            let Some(payload) = message.value.into_string() else { continue };
            // Joining and leaving a server must stay ordered with that server's own events.
            let key = match (topic, serde_json::from_str::<Envelope>(&payload)) {
                (Topic::User(_), Ok(e)) if matches!(e.t, "SERVER_CREATE" | "SERVER_DELETE") => {
                    fields(e.d).id.map_or(0, |i| i.0)
                }
                (Topic::User(id) | Topic::Guild(id), _) => id,
            };
            // Ids are snowflakes: mix the bits before taking the remainder.
            let shard = ((key as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 32) as usize % shards.len();
            match shards[shard].try_send(Routed { topic, payload }) {
                Ok(()) => {}
                // One overloaded shard must not stall the others: its listeners start over.
                Err(TrySendError::Full(_)) => {
                    tracing::warn!(?topic, "shard overloaded; resynchronising listeners");
                    self.listeners(topic).iter().for_each(|p| p.kill(close::RESYNC));
                }
                Err(TrySendError::Closed(_)) => return,
            }
        }
    }

    async fn shard(self: Arc<Self>, db: Pool, mut inbox: mpsc::Receiver<Routed>) {
        let mut visibility = Visibility::new();
        let mut prune = tokio::time::interval(VISIBILITY_TTL);
        loop {
            tokio::select! {
                routed = inbox.recv() => match routed {
                    Some(r) => self.deliver(&db, &mut visibility, r).await,
                    None => return,
                },
                _ = prune.tick() => {
                    visibility.retain(|_, channels| {
                        channels.retain(|_, (at, _)| at.elapsed() < VISIBILITY_TTL);
                        !channels.is_empty()
                    });
                }
            }
        }
    }

    async fn deliver(self: &Arc<Self>, db: &Pool, visibility: &mut Visibility, routed: Routed) {
        let Ok(event) = serde_json::from_str::<Envelope>(&routed.payload) else {
            tracing::warn!("malformed event");
            return;
        };
        match routed.topic {
            Topic::User(user) => {
                let peers = self.listeners(routed.topic);
                match event.t {
                    // Internal: never forwarded.
                    "SESSION_REVOKE" => {
                        let sid = fields(event.d).sid.map(|i| i.0);
                        peers.iter().filter(|p| Some(p.sid) == sid).for_each(|p| p.kill(close::AUTH_FAILED));
                        return;
                    }
                    "SERVER_CREATE" | "SERVER_DELETE" => {
                        if let Some(server) = fields(event.d).id {
                            let topic = [Topic::Guild(server.0)];
                            visibility.remove(&server.0);
                            if event.t == "SERVER_CREATE" {
                                for peer in &peers {
                                    if !self.join(peer.id, &topic).await {
                                        peer.kill(close::RESYNC);
                                    }
                                }
                                // Checked after subscribing: a removal that overtook this
                                // event must not leave the user listening.
                                match presence::is_member(db, server.0, user).await {
                                    Ok(true) => {}
                                    Ok(false) => {
                                        for peer in &peers {
                                            self.leave(peer.id, &topic).await;
                                        }
                                        return;
                                    }
                                    Err(error) => {
                                        tracing::warn!(%error, "membership check failed");
                                        peers.iter().for_each(|p| p.kill(close::RESYNC));
                                        return;
                                    }
                                }
                            } else {
                                for peer in &peers {
                                    self.leave(peer.id, &topic).await;
                                }
                            }
                        }
                    }
                    _ => {}
                }
                debug_assert!(peers.iter().all(|p| p.user == user));
                send_all(&peers, &event);
            }
            Topic::Guild(server) => {
                if matches!(
                    event.t,
                    "ROLE_CREATE" | "ROLE_UPDATE" | "ROLE_DELETE" | "MEMBER_ROLE_UPDATE" | "MEMBER_ADD"
                        | "MEMBER_REMOVE" | "CHANNEL_PERMISSIONS_UPDATE" | "CHANNEL_CREATE"
                        | "CHANNEL_UPDATE" | "CHANNEL_DELETE"
                ) {
                    visibility.remove(&server);
                }
                if event.t == "MEMBER_REMOVE"
                    && let Some(gone) = fields(event.d).user_id
                {
                    for peer in self.listeners(Topic::User(gone.0)) {
                        self.leave(peer.id, &[routed.topic]).await;
                    }
                }
                let mut peers = self.listeners(routed.topic);
                if let Some(channel) = event.c {
                    let (_, known) = visibility
                        .entry(server)
                        .or_default()
                        .entry(channel.0)
                        .and_modify(|(at, known)| {
                            if at.elapsed() >= VISIBILITY_TTL {
                                *at = Instant::now();
                                known.clear();
                            }
                        })
                        .or_insert_with(|| (Instant::now(), HashMap::new()));
                    let mut unknown: Vec<i64> = peers.iter().map(|p| p.user).filter(|u| !known.contains_key(u)).collect();
                    unknown.sort_unstable();
                    unknown.dedup();
                    if !unknown.is_empty() {
                        match access::viewers(db, server, channel.0, &unknown).await {
                            Ok(can) => known.extend(unknown.iter().map(|u| (*u, can.contains(u)))),
                            Err(error) => {
                                // Fail closed, and make the affected clients refetch.
                                tracing::warn!(%error, "visibility lookup failed");
                                peers.iter().filter(|p| unknown.contains(&p.user)).for_each(|p| p.kill(close::RESYNC));
                            }
                        }
                    }
                    peers.retain(|p| known.get(&p.user) == Some(&true));
                }
                send_all(&peers, &event);
                if event.t == "SERVER_DELETE" {
                    for peer in &peers {
                        self.leave(peer.id, &[routed.topic]).await;
                    }
                }
            }
        }
    }

    // ── Registry ────────────────────────────────────────────────────

    fn registry(&self) -> std::sync::MutexGuard<'_, Registry> {
        self.registry.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn listeners(&self, topic: Topic) -> Vec<Arc<Peer>> {
        self.registry().topics.get(&topic).map(|m| m.values().cloned().collect()).unwrap_or_default()
    }

    /// Closes everyone connected right now, spread over a few seconds so that they do not
    /// all rebuild their state against the database at once.
    fn resync_all(&self) {
        let peers: Vec<Arc<Peer>> = self.registry().peers.values().map(|(p, _)| p.clone()).collect();
        tokio::spawn(async move {
            let pause = RESYNC_SPREAD / (peers.len() / RESYNC_BATCH + 1) as u32;
            for batch in peers.chunks(RESYNC_BATCH) {
                batch.iter().for_each(|p| p.kill(close::RESYNC));
                tokio::time::sleep(pause).await;
            }
        });
    }

    pub fn servers_of(&self, peer: u64) -> Vec<i64> {
        self.registry().peers.get(&peer).map_or_else(Vec::new, |(_, topics)| {
            topics.iter().filter_map(|t| match t {
                Topic::Guild(id) => Some(*id),
                Topic::User(_) => None,
            })
            .collect()
        })
    }

    /// `None` when the user already has `max_sessions` connections on this node.
    pub fn register(&self, user: i64, sid: i64, max_sessions: usize) -> Option<(Arc<Peer>, mpsc::Receiver<Utf8Bytes>)> {
        let (queue, inbox) = mpsc::channel(QUEUE);
        let mut r = self.registry();
        let count = r.sessions.entry(user).or_default();
        if *count >= max_sessions {
            return None;
        }
        *count += 1;
        let peer = Arc::new(Peer {
            id: self.next.fetch_add(1, Ordering::Relaxed),
            user,
            sid,
            queue,
            closing: CancellationToken::new(),
            reason: OnceLock::new(),
        });
        r.peers.insert(peer.id, (peer.clone(), HashSet::new()));
        Some((peer, inbox))
    }

    /// Runs as its own task: a connection dropped halfway must not leave the registry
    /// claiming a Redis subscription that was never sent.
    pub async fn join(self: &Arc<Self>, peer: u64, topics: &[Topic]) -> bool {
        let (hub, topics) = (self.clone(), topics.to_vec());
        tokio::spawn(async move { hub.subscribe(peer, &topics).await })
            .await
            .is_ok_and(|r| r.inspect_err(|error| tracing::warn!(%error, "subscribe failed")).is_ok())
    }

    async fn subscribe(&self, peer: u64, topics: &[Topic]) -> Result<(), fred::error::Error> {
        let _order = self.subscriptions.lock().await;
        let fresh: Vec<Topic> = {
            let mut r = self.registry();
            let Some((handle, joined)) = r.peers.get_mut(&peer) else { return Ok(()) };
            let handle = handle.clone();
            let added: Vec<Topic> = topics.iter().copied().filter(|t| joined.insert(*t)).collect();
            let mut fresh = Vec::new();
            for topic in added {
                let members = r.topics.entry(topic).or_default();
                if members.is_empty() {
                    fresh.push(topic);
                }
                members.insert(peer, handle.clone());
            }
            fresh
        };
        if fresh.is_empty() {
            return Ok(());
        }
        let names: Vec<String> = fresh.iter().map(|t| t.name()).collect();
        if let Err(error) = self.redis.subscribe(names).await {
            // Undo, so the next listener tries again.
            let mut r = self.registry();
            for topic in fresh {
                if let Some((_, joined)) = r.peers.get_mut(&peer) {
                    joined.remove(&topic);
                }
                forget(&mut r, topic, peer);
            }
            return Err(error);
        }
        Ok(())
    }

    pub async fn leave(&self, peer: u64, topics: &[Topic]) {
        let _order = self.subscriptions.lock().await;
        let empty: Vec<String> = {
            let mut r = self.registry();
            let Some((_, joined)) = r.peers.get_mut(&peer) else { return };
            let removed: Vec<Topic> = topics.iter().copied().filter(|t| joined.remove(t)).collect();
            removed.into_iter().filter(|t| forget(&mut r, *t, peer)).map(Topic::name).collect()
        };
        self.unsubscribe(empty).await;
    }

    pub async fn remove(&self, peer: u64) {
        let _order = self.subscriptions.lock().await;
        let empty: Vec<String> = {
            let mut r = self.registry();
            let Some((handle, joined)) = r.peers.remove(&peer) else { return };
            if let Some(n) = r.sessions.get_mut(&handle.user) {
                *n -= 1;
                if *n == 0 {
                    r.sessions.remove(&handle.user);
                }
            }
            joined.into_iter().filter(|t| forget(&mut r, *t, peer)).map(Topic::name).collect()
        };
        self.unsubscribe(empty).await;
    }

    async fn unsubscribe(&self, topics: Vec<String>) {
        if !topics.is_empty()
            && let Err(error) = self.redis.unsubscribe(topics).await
        {
            // Harmless: events for a topic with no listeners are discarded.
            tracing::warn!(%error, "unsubscribe failed");
        }
    }
}

/// `true` if the topic has no listeners left.
fn forget(r: &mut Registry, topic: Topic, peer: u64) -> bool {
    let Some(members) = r.topics.get_mut(&topic) else { return false };
    members.remove(&peer);
    let empty = members.is_empty();
    if empty {
        r.topics.remove(&topic);
    }
    empty
}

fn fields(d: &RawValue) -> Fields {
    serde_json::from_str(d.get()).unwrap_or_default()
}

/// Splices the untouched payload into a `DISPATCH` frame, without re-parsing it.
fn dispatch(t: &str, d: &RawValue) -> Option<Utf8Bytes> {
    let name = serde_json::to_string(t).ok()?;
    Some(format!(r#"{{"op":"DISPATCH","d":{{"t":{name},"d":{}}}}}"#, d.get()).into())
}

fn send_all(peers: &[Arc<Peer>], event: &Envelope<'_>) {
    if peers.is_empty() {
        return;
    }
    if let Some(frame) = dispatch(event.t, event.d) {
        peers.iter().for_each(|p| p.send(frame.clone()));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use relay_protocol::gateway::ServerFrame;

    #[test]
    fn spliced_dispatch_is_a_valid_server_frame() {
        let payload = r#"{"t":"MESSAGE_CREATE","c":"5","d":{"content":"a \"quote\""}}"#;
        let e: Envelope = serde_json::from_str(payload).unwrap();
        assert_eq!(e.c, Some(Id(5)));
        let frame = dispatch(e.t, e.d).unwrap();
        match serde_json::from_str::<ServerFrame>(&frame).unwrap() {
            ServerFrame::Dispatch { t, d } => {
                assert_eq!(t, "MESSAGE_CREATE");
                assert_eq!(d["content"], "a \"quote\"");
            }
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn topics_round_trip() {
        for t in [Topic::Guild(7), Topic::User(9)] {
            assert_eq!(Topic::parse(&t.name()), Some(t));
        }
        assert_eq!(Topic::parse("rl:1"), None);
    }
}

//! The life of one WebSocket connection.
use crate::{Gateway, hub::{Peer, Topic}};
use futures_util::{SinkExt, StreamExt};
use relay_auth::{Claims, TokenKind};
use relay_db::{access, events, presence, social, users, guilds};
use relay_protocol::{Id, Permissions, gateway::{ClientFrame, Ready, ServerFrame, close}};
use serde_json::json;
use std::{net::IpAddr, sync::Arc, time::Duration};
use tokio::{net::TcpStream, time::{Instant, timeout}};
use tokio_tungstenite::{
    WebSocketStream, accept_hdr_async_with_config,
    tungstenite::{
        Message, Utf8Bytes,
        handshake::server::{ErrorResponse, Request, Response},
        http::StatusCode,
        protocol::{CloseFrame, WebSocketConfig, frame::coding::CloseCode},
    },
};

const HANDSHAKE: Duration = Duration::from_secs(10);
const SEND: Duration = Duration::from_secs(10);
const REFUSAL: Duration = Duration::from_secs(1);
/// Subscriptions are compared with the database every this many heartbeats.
const RECONCILE_EVERY: u32 = 4;
/// Client frames allowed per minute.
const FRAMES_PER_MINUTE: u32 = 120;
const GOING_AWAY: u16 = 1001;
const INTERNAL: u16 = 1011;

type Socket = WebSocketStream<TcpStream>;
/// Why the connection ends: a close code, or `None` if the socket is already gone.
type Ended = Option<u16>;

fn socket_config() -> WebSocketConfig {
    // The library defaults to 128 KiB buffers per connection; clients only send tiny frames.
    WebSocketConfig::default()
        .read_buffer_size(4 * 1024)
        .write_buffer_size(0)
        .max_write_buffer_size(2 * 1024 * 1024)
        .max_message_size(Some(8 * 1024))
        .max_frame_size(Some(8 * 1024))
}

/// Counts a not-yet-identified connection against its address until dropped.
struct Pending<'a> {
    gateway: &'a Gateway,
    ip: IpAddr,
}

impl<'a> Pending<'a> {
    fn admit(gateway: &'a Gateway, ip: IpAddr) -> Option<Self> {
        let mut map = gateway.pending.lock().unwrap_or_else(|e| e.into_inner());
        let n = map.entry(ip).or_default();
        if *n >= gateway.config.max_pending_per_ip {
            return None;
        }
        *n += 1;
        Some(Self { gateway, ip })
    }
}

impl Drop for Pending<'_> {
    fn drop(&mut self) {
        let mut map = self.gateway.pending.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(n) = map.get_mut(&self.ip) {
            *n -= 1;
            if *n == 0 {
                map.remove(&self.ip);
            }
        }
    }
}

async fn send(socket: &mut Socket, frame: Utf8Bytes) -> Result<(), Ended> {
    match timeout(SEND, socket.send(Message::Text(frame))).await {
        Ok(Ok(())) => Ok(()),
        _ => Err(None),
    }
}

fn encode(frame: &ServerFrame) -> Result<Utf8Bytes, Ended> {
    serde_json::to_string(frame).map(Into::into).map_err(|_| Some(INTERNAL))
}

fn failed(error: impl std::fmt::Display) -> Ended {
    tracing::warn!(%error, "gateway session failed");
    Some(INTERNAL)
}

fn parse(message: Message) -> Result<Option<ClientFrame>, Ended> {
    match message {
        Message::Text(text) => serde_json::from_str(&text).map(Some).map_err(|_| Some(close::BAD_FRAME)),
        Message::Binary(_) => Err(Some(close::BAD_FRAME)),
        Message::Close(_) => Err(None),
        // Pings are answered by the library.
        _ => Ok(None),
    }
}

async fn close_with(mut socket: Socket, ended: Ended, patience: Duration) {
    if let Some(code) = ended {
        let frame = CloseFrame { code: CloseCode::from(code), reason: Utf8Bytes::default() };
        let _ = timeout(patience, async {
            socket.close(Some(frame)).await?;
            // Wait for the peer's side of the closing handshake.
            while let Some(m) = socket.next().await {
                m?;
            }
            Ok::<_, tokio_tungstenite::tungstenite::Error>(())
        })
        .await;
    }
}

pub async fn run(gateway: Arc<Gateway>, stream: TcpStream, peer_ip: IpAddr) {
    let _ = stream.set_nodelay(true);
    let mut forwarded = None;
    let trust = gateway.config.trust_proxy;
    #[allow(clippy::result_large_err)] // signature fixed by the library
    let check = |request: &Request, response: Response| {
        if request.uri().path() != "/gateway" {
            let mut refusal = ErrorResponse::new(None);
            *refusal.status_mut() = StatusCode::NOT_FOUND;
            return Err(refusal);
        }
        if trust {
            forwarded = request
                .headers()
                .get_all("x-forwarded-for")
                .iter()
                .next_back()
                .and_then(|v| v.to_str().ok())
                .and_then(|v| v.rsplit(',').next())
                .and_then(|v| v.trim().parse().ok());
        }
        Ok(response)
    };
    // Behind a proxy every peer address is the proxy's, so the limit applies after the upgrade.
    let direct = if trust { None } else { Pending::admit(&gateway, peer_ip) };
    if !trust && direct.is_none() {
        return;
    }
    let accept = accept_hdr_async_with_config(stream, check, Some(socket_config()));
    let Ok(Ok(mut socket)) = timeout(HANDSHAKE, accept).await else { return };
    let pending = match direct {
        Some(p) => Some(p),
        None => Pending::admit(&gateway, forwarded.unwrap_or(peer_ip)),
    };
    if pending.is_none() {
        return close_with(socket, Some(close::RATE_LIMITED), REFUSAL).await;
    }

    let claims = tokio::select! {
        c = identify(&gateway, &mut socket) => c,
        () = gateway.shutdown.cancelled() => Err(Some(GOING_AWAY)),
    };
    match claims {
        Ok(claims) => {
            drop(pending);
            let ended = session(&gateway, &mut socket, claims).await;
            close_with(socket, ended, SEND).await;
        }
        // Still counted against the address while closing, and not waited on for long.
        Err(ended) => close_with(socket, ended, REFUSAL).await,
    }
}

/// `HELLO`, then wait for a valid `IDENTIFY`.
async fn identify(gateway: &Gateway, socket: &mut Socket) -> Result<Claims, Ended> {
    let hello = ServerFrame::Hello { heartbeat_interval_ms: gateway.config.heartbeat_ms };
    send(socket, encode(&hello)?).await?;
    let wait = async {
        loop {
            let Some(Ok(message)) = socket.next().await else { return Err(None) };
            match parse(message)? {
                Some(ClientFrame::Identify { token }) => return Ok(token),
                Some(_) => return Err(Some(close::NOT_IDENTIFIED)),
                None => {}
            }
        }
    };
    let token = timeout(HANDSHAKE, wait).await.map_err(|_| Some(close::NOT_IDENTIFIED))??;
    let claims = gateway.keys.verify(TokenKind::Access, &token).map_err(|_| Some(close::AUTH_FAILED))?;
    if gateway.cache.is_revoked(claims.sid).await.map_err(failed)? {
        return Err(Some(close::AUTH_FAILED));
    }
    if gateway.cache.rate_limit(&format!("identify:{}", claims.sub), 30, 60_000).await.map_err(failed)? > 0 {
        return Err(Some(close::RATE_LIMITED));
    }
    Ok(claims)
}

/// Registers, runs and always cleans up one identified connection.
async fn session(gateway: &Gateway, socket: &mut Socket, claims: Claims) -> Ended {
    let max = gateway.config.max_sessions_per_user;
    let Some((peer, mut inbox)) = gateway.hub.register(claims.sub, claims.sid, max) else {
        return Some(close::TOO_MANY_SESSIONS);
    };
    // Unique across nodes and restarts.
    let tag = format!("{:016x}", rand::random::<u64>());
    // When set, a status change still has to be announced.
    let mut owed = None;
    let ended = tokio::select! {
        r = connected(gateway, socket, &peer, &mut inbox, &tag, &mut owed) => r.err().flatten(),
        code = peer.killed() => Some(code),
        () = gateway.shutdown.cancelled() => Some(GOING_AWAY),
    };
    gateway.hub.remove(peer.id).await;
    match gateway.cache.presence_drop(peer.user, &tag).await {
        Ok(true) if owed.is_none() => {
            if let Err(error) = gateway.announce_departure(peer.user).await {
                tracing::warn!(%error, "presence not announced");
            }
        }
        Ok(_) => {}
        Err(error) => tracing::warn!(%error, "presence not cleared"),
    }
    if owed.is_some()
        && let Err(error) = presence::announce(&gateway.db, &gateway.cache, peer.user).await
    {
        tracing::warn!(%error, "presence not announced");
    }
    ended
}

fn presence_ttl(gateway: &Gateway) -> u64 {
    gateway.config.heartbeat_ms * 2 + 5_000
}

/// Subscribes first and reads state second, so nothing falls between the two.
async fn ready(gateway: &Gateway, peer: &Peer) -> Result<Utf8Bytes, Ended> {
    let (db, user) = (&gateway.db, peer.user);
    let subscribed = |ok: bool| if ok { Ok(()) } else { Err(Some(close::RESYNC)) };
    subscribed(gateway.hub.join(peer.id, &[Topic::User(user)]).await)?;
    // A logout between IDENTIFY and this subscription would otherwise go unheard.
    if gateway.cache.is_revoked(peer.sid).await.map_err(failed)? {
        return Err(Some(close::AUTH_FAILED));
    }
    let before = presence::guild_ids(db, user).await.map_err(failed)?;
    let topics: Vec<Topic> = before.iter().map(|g| Topic::Guild(*g)).collect();
    subscribed(gateway.hub.join(peer.id, &topics).await)?;
    // Drop anything left (or been removed from) while subscribing.
    let servers = guilds::list_for_user(db, user).await.map_err(failed)?;
    let gone: Vec<Topic> = before
        .iter()
        .filter(|g| !servers.iter().any(|s| s.id.0 == **g))
        .map(|g| Topic::Guild(*g))
        .collect();
    gateway.hub.leave(peer.id, &gone).await;

    let me = users::me(db, user).await.map_err(failed)?.ok_or(Some(close::AUTH_FAILED))?;
    let dms = social::list_dms(db, user).await.map_err(failed)?;
    let relationships = social::relationships(db, user).await.map_err(failed)?;
    let mut known: Vec<i64> = dms
        .iter()
        .flat_map(|c| c.recipients.iter().map(|u| u.id.0))
        .chain(relationships.iter().filter(|r| r.kind == "friend").map(|r| r.user.id.0))
        .filter(|id| *id != user)
        .collect();
    known.sort_unstable();
    known.dedup();
    let known = presence::related(db, user, &known).await.map_err(failed)?;
    let presences = presence::statuses(db, &gateway.cache, &known).await.map_err(failed)?;
    encode(&ServerFrame::Ready(Box::new(Ready { user: me, servers, dms, presences })))
}

async fn connected(
    gateway: &Gateway,
    socket: &mut Socket,
    peer: &Peer,
    inbox: &mut tokio::sync::mpsc::Receiver<Utf8Bytes>,
    tag: &str,
    owed: &mut Option<Instant>,
) -> Result<(), Ended> {
    let snapshot = {
        let _turn = gateway.building.acquire().await.map_err(failed)?;
        ready(gateway, peer).await?
    };
    let first = gateway.cache.presence_touch(peer.user, tag, presence_ttl(gateway)).await.map_err(failed)?;
    send(socket, snapshot).await?;
    if first && !presence::is_invisible(&gateway.db, peer.user).await.map_err(failed)? {
        presence::announce(&gateway.db, &gateway.cache, peer.user).await.map_err(failed)?;
    }

    // A client gets two intervals before it is presumed dead.
    let patience = Duration::from_millis(gateway.config.heartbeat_ms * 2);
    let mut deadline = Instant::now() + patience;
    let (mut window, mut frames) = (Instant::now(), 0u32);
    let mut beats = 0u32;
    loop {
        tokio::select! {
            queued = inbox.recv() => {
                let Some(frame) = queued else { return Err(Some(close::RESYNC)) };
                send(socket, frame).await?;
            }
            incoming = socket.next() => {
                let Some(Ok(message)) = incoming else { return Err(None) };
                if window.elapsed() >= Duration::from_secs(60) {
                    (window, frames) = (Instant::now(), 0);
                }
                // Pings count too, so they cannot be used to flood.
                frames += 1;
                if frames > FRAMES_PER_MINUTE.max((120_000 / gateway.config.heartbeat_ms) as u32) {
                    return Err(Some(close::RATE_LIMITED));
                }
                let Some(frame) = parse(message)? else { continue };
                let beat = matches!(frame, ClientFrame::Heartbeat);
                if beat {
                    deadline = Instant::now() + patience;
                }
                handle(gateway, socket, peer, tag, frame, owed).await?;
                if beat {
                    beats += 1;
                    if beats.is_multiple_of(RECONCILE_EVERY) {
                        reconcile(gateway, peer).await?;
                    }
                }
            }
            () = due(*owed) => {
                *owed = None;
                presence::announce(&gateway.db, &gateway.cache, peer.user).await.map_err(failed)?;
            }
            () = tokio::time::sleep_until(deadline) => return Err(Some(close::HEARTBEAT_TIMEOUT)),
        }
    }
}

async fn due(at: Option<Instant>) {
    match at {
        Some(at) => tokio::time::sleep_until(at).await,
        None => std::future::pending().await,
    }
}

/// Repairs subscriptions if a membership event was lost.
async fn reconcile(gateway: &Gateway, peer: &Peer) -> Result<(), Ended> {
    let held = gateway.hub.servers_of(peer.id);
    let actual = presence::guild_ids(&gateway.db, peer.user).await.map_err(failed)?;
    let extra: Vec<Topic> = held.iter().filter(|g| !actual.contains(g)).map(|g| Topic::Guild(*g)).collect();
    gateway.hub.leave(peer.id, &extra).await;
    if actual.iter().any(|g| !held.contains(g)) {
        // Events were missed, so the client has to start over.
        return Err(Some(close::RESYNC));
    }
    Ok(())
}

async fn handle(
    gateway: &Gateway,
    socket: &mut Socket,
    peer: &Peer,
    tag: &str,
    frame: ClientFrame,
    owed: &mut Option<Instant>,
) -> Result<(), Ended> {
    let (db, cache, user) = (&gateway.db, &gateway.cache, peer.user);
    match frame {
        ClientFrame::Identify { .. } => return Err(Some(close::ALREADY_IDENTIFIED)),
        ClientFrame::Heartbeat => {
            // Catches a revocation whose event was lost.
            if cache.is_revoked(peer.sid).await.map_err(failed)? {
                return Err(Some(close::AUTH_FAILED));
            }
            if cache.presence_touch(user, tag, presence_ttl(gateway)).await.map_err(failed)?
                && !presence::is_invisible(db, user).await.map_err(failed)?
            {
                presence::announce(db, cache, user).await.map_err(failed)?;
            }
            send(socket, encode(&ServerFrame::HeartbeatAck)?).await?;
        }
        ClientFrame::PresenceUpdate { status } => {
            // The choice is stored at once; only telling others is throttled, never dropped.
            presence::choose(db, user, status).await.map_err(failed)?;
            match cache.rate_limit(&format!("presence:{user}"), 5, 20_000).await.map_err(failed)? {
                0 => {
                    *owed = None;
                    presence::announce(db, cache, user).await.map_err(failed)?;
                }
                wait => *owed = Some(Instant::now() + Duration::from_millis(wait)),
            }
        }
        ClientFrame::Typing { channel_id } => typing(gateway, user, channel_id.0).await?,
        ClientFrame::RequestPresence { user_ids } => {
            if user_ids.len() > 100 {
                return Err(Some(close::BAD_FRAME));
            }
            let ids: Vec<i64> = user_ids.iter().map(|i| i.0).collect();
            let allowed = presence::related(db, user, &ids).await.map_err(failed)?;
            let found = presence::statuses(db, cache, &allowed).await.map_err(failed)?;
            send(socket, encode(&ServerFrame::Presences(found))?).await?;
        }
    }
    Ok(())
}

/// Silently ignored without permission to speak, or when repeated within 5 seconds.
async fn typing(gateway: &Gateway, user: i64, channel: i64) -> Result<(), Ended> {
    let key = format!("typing:{user}:{channel}");
    if gateway.cache.rate_limit(&key, 1, 5_000).await.map_err(failed)? > 0 {
        return Ok(());
    }
    let found = {
        let mut conn = gateway.db.acquire().await.map_err(failed)?;
        access::channel(&mut conn, user, channel).await.map_err(failed)?
    };
    let Some(a) = found.filter(|a| a.permissions.contains(Permissions::SEND_MESSAGES)) else { return Ok(()) };
    let data = json!({ "channel_id": Id(channel), "user_id": Id(user) });
    match a.channel.server_id {
        Some(s) => events::publish(&gateway.cache, events::guild_topic(s.0), "TYPING_START", Some(channel), &data).await,
        None => {
            for id in a.recipients.into_iter().filter(|id| *id != user) {
                events::publish(&gateway.cache, events::user_topic(id), "TYPING_START", None, &data).await;
            }
        }
    }
    Ok(())
}

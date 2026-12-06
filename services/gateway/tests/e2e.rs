//! Gateway tests against live PostgreSQL and Redis, driven through the real REST API.
//!   DATABASE_URL=... REDIS_URL=... cargo test -p relay-gateway -- --ignored
use axum::{
    Router,
    body::{Body, to_bytes},
    http::{HeaderMap, Method, Request, StatusCode, header},
};
use futures_util::{SinkExt, StreamExt};
use relay_api::AppState;
use relay_common::config::{ApiConfig, GatewayConfig};
use relay_gateway::Gateway;
use serde_json::{Value, json};
use std::{
    net::SocketAddr,
    process::Command,
    sync::atomic::{AtomicU16, Ordering},
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::{net::{TcpListener, TcpStream}, time::timeout};
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async, tungstenite::Message};
use tokio_util::sync::CancellationToken;
use tower::ServiceExt;

static NODE: AtomicU16 = AtomicU16::new(500);
const WAIT: Duration = Duration::from_secs(5);

struct World {
    api: Router,
    state: AppState,
    addr: SocketAddr,
    stop: CancellationToken,
    served: tokio::task::JoinHandle<anyhow::Result<()>>,
    run: u128,
}

async fn world(heartbeat_ms: u64) -> World {
    let run = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos();
    let dir = std::env::temp_dir().join(format!("relay-gw-{run}"));
    std::fs::create_dir_all(&dir).unwrap();
    let (private, public) = (dir.join("k.pem"), dir.join("k.pub"));
    let openssl = |args: &[&str]| assert!(Command::new("openssl").args(args).status().unwrap().success());
    openssl(&["genpkey", "-algorithm", "ed25519", "-out", private.to_str().unwrap()]);
    openssl(&["pkey", "-in", private.to_str().unwrap(), "-pubout", "-out", public.to_str().unwrap()]);
    let database = std::env::var("DATABASE_URL").unwrap();
    let redis = std::env::var("REDIS_URL").unwrap();
    let state = AppState::connect(ApiConfig {
        database_url: database.clone().into(),
        redis_url: redis.clone().into(),
        bind: "127.0.0.1:0".parse().unwrap(),
        node_id: NODE.fetch_add(1, Ordering::Relaxed),
        db_max_connections: 5,
        jwt_private_key_path: private.display().to_string(),
        jwt_public_key_path: public.display().to_string(),
        storage_url: format!("file://{}", dir.join("files").display()),
        max_upload_bytes: 1 << 20,
        user_storage_bytes: 1 << 24,
        cookie_secure: true,
        trust_proxy: true,
    })
    .await
    .unwrap();
    relay_db::MIGRATOR.run(&state.db).await.unwrap();
    let stop = CancellationToken::new();
    let gateway = Gateway::connect(
        GatewayConfig {
            database_url: database.into(),
            redis_url: redis.into(),
            bind: "127.0.0.1:0".parse().unwrap(),
            db_max_connections: 5,
            jwt_public_key_path: public.display().to_string(),
            heartbeat_ms,
            max_connections: 100,
            max_sessions_per_user: 2,
            max_pending_per_ip: 20,
            trust_proxy: false,
        },
        stop.clone(),
    )
    .await
    .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let served = tokio::spawn(gateway.serve(listener));
    World { api: relay_api::router(state.clone()), state, addr, stop, served, run }
}

struct User {
    id: String,
    token: String,
    cookie: String,
}

struct Client(WebSocketStream<MaybeTlsStream<TcpStream>>);

impl Client {
    async fn send(&mut self, frame: Value) {
        self.0.send(Message::text(frame.to_string())).await.unwrap();
    }

    async fn frame(&mut self) -> Value {
        loop {
            match timeout(WAIT, self.0.next()).await.expect("timed out").expect("closed").unwrap() {
                Message::Text(t) => return serde_json::from_str(&t).unwrap(),
                Message::Close(c) => panic!("closed: {c:?}"),
                _ => {}
            }
        }
    }

    /// Reads until a dispatch called `name` matches, returning everything skipped as well.
    async fn until(&mut self, name: &str, matches: impl Fn(&Value) -> bool) -> (Value, Vec<Value>) {
        let mut skipped = Vec::new();
        loop {
            let f = self.frame().await;
            if f["op"] == "DISPATCH" && f["d"]["t"] == name && matches(&f["d"]["d"]) {
                return (f["d"]["d"].clone(), skipped);
            }
            skipped.push(f);
        }
    }

    async fn presence_of(&mut self, who: &User, status: &str) {
        self.until("PRESENCE_UPDATE", |d| d["user_id"] == who.id && d["status"] == status).await;
    }

    async fn close_code(&mut self) -> u16 {
        loop {
            match timeout(WAIT, self.0.next()).await.expect("timed out") {
                Some(Ok(Message::Close(Some(c)))) => return c.code.into(),
                Some(Ok(_)) => {}
                other => panic!("ended without a close code: {other:?}"),
            }
        }
    }
}

impl World {
    async fn raw(&self, req: Request<Body>) -> (StatusCode, HeaderMap, Value) {
        let (parts, body) = self.api.clone().oneshot(req).await.unwrap().into_parts();
        let bytes = to_bytes(body, usize::MAX).await.unwrap();
        (parts.status, parts.headers, serde_json::from_slice(&bytes).unwrap_or(Value::Null))
    }

    async fn call(&self, who: &User, method: Method, path: &str, body: Option<Value>) -> Value {
        let req = Request::builder()
            .method(method)
            .uri(format!("/api/v1{path}"))
            .header(header::AUTHORIZATION, format!("Bearer {}", who.token))
            .header(header::CONTENT_TYPE, "application/json")
            .body(body.map_or_else(Body::empty, |b| Body::from(b.to_string())))
            .unwrap();
        let (status, _, v) = self.raw(req).await;
        assert!(status.is_success(), "{path}: {status} {v}");
        v
    }

    async fn user(&self, name: &str) -> User {
        let tag = format!("{name}{}", self.run % 10_000_000_000);
        let body = json!({ "username": tag, "email": format!("{tag}@example.com"), "password": "a long enough password" });
        let req = Request::post("/api/v1/auth/register")
            .header("x-forwarded-for", &tag)
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(body.to_string()))
            .unwrap();
        let (status, headers, v) = self.raw(req).await;
        assert_eq!(status, StatusCode::CREATED, "{v}");
        User {
            id: v["user"]["id"].as_str().unwrap().into(),
            token: v["access_token"].as_str().unwrap().into(),
            cookie: headers[header::SET_COOKIE].to_str().unwrap().split(';').next().unwrap().into(),
        }
    }

    async fn socket(&self) -> Client {
        let (ws, _) = connect_async(format!("ws://{}/gateway", self.addr)).await.unwrap();
        let mut c = Client(ws);
        assert_eq!(c.frame().await["op"], "HELLO");
        c
    }

    async fn connect(&self, who: &User) -> (Client, Value) {
        let mut c = self.socket().await;
        c.send(json!({ "op": "IDENTIFY", "d": { "token": who.token } })).await;
        let ready = c.frame().await;
        assert_eq!(ready["op"], "READY", "{ready}");
        (c, ready["d"].clone())
    }

    /// A server owned by `owner` that `others` have joined: (server id, #general id).
    async fn server(&self, owner: &User, others: &[&User]) -> (String, String, String) {
        let s = self.call(owner, Method::POST, "/servers", Some(json!({ "name": "gw" }))).await;
        let sid = s["id"].as_str().unwrap().to_owned();
        let invite = self.call(owner, Method::POST, &format!("/servers/{sid}/invites"), Some(json!({}))).await;
        let join = format!("/invites/{}/join", invite["code"].as_str().unwrap());
        for u in others {
            self.call(u, Method::POST, &join, None).await;
        }
        let detail = self.call(owner, Method::GET, &format!("/servers/{sid}"), None).await;
        let general = detail["channels"].as_array().unwrap().iter().find(|c| c["kind"] == 0).unwrap()["id"]
            .as_str()
            .unwrap()
            .to_owned();
        (sid, general, join)
    }

    /// Retries when the (intentional) send rate limit pushes back.
    async fn say(&self, who: &User, channel: &str, text: &str) {
        loop {
            let req = Request::builder()
                .method(Method::POST)
                .uri(format!("/api/v1/channels/{channel}/messages"))
                .header(header::AUTHORIZATION, format!("Bearer {}", who.token))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(json!({ "content": text }).to_string()))
                .unwrap();
            let (status, _, v) = self.raw(req).await;
            if status == StatusCode::TOO_MANY_REQUESTS {
                tokio::time::sleep(Duration::from_millis(1_000)).await;
                continue;
            }
            assert!(status.is_success(), "say: {status} {v}");
            return;
        }
    }
}

#[tokio::test]
#[ignore = "needs PostgreSQL and Redis"]
async fn handshake_rules_and_limits() {
    let w = world(20_000).await;
    let u = w.user("hs").await;

    let mut c = w.socket().await;
    c.send(json!({ "op": "HEARTBEAT" })).await;
    assert_eq!(c.close_code().await, 4003);

    let mut c = w.socket().await;
    c.send(json!({ "op": "IDENTIFY", "d": { "token": "garbage" } })).await;
    assert_eq!(c.close_code().await, 4004);

    let mut c = w.socket().await;
    c.0.send(Message::text("not json")).await.unwrap();
    assert_eq!(c.close_code().await, 4001);

    assert!(connect_async(format!("ws://{}/elsewhere", w.addr)).await.is_err());

    let (mut a, ready) = w.connect(&u).await;
    assert_eq!(ready["user"]["id"], u.id);
    a.send(json!({ "op": "HEARTBEAT" })).await;
    while a.frame().await["op"] != "HEARTBEAT_ACK" {}
    a.send(json!({ "op": "IDENTIFY", "d": { "token": u.token } })).await;
    assert_eq!(a.close_code().await, 4005);

    // Refused sockets that never answer the close still count against their address.
    let mut rude = Vec::new();
    for _ in 0..30 {
        let url = format!("ws://{}/gateway", w.addr);
        let Ok((mut ws, _)) = connect_async(url).await else { continue };
        let _ = ws.send(Message::text("junk")).await;
        rude.push(ws);
    }
    assert!(rude.len() <= 20, "pending cap not enforced: {}", rude.len());
    tokio::time::sleep(Duration::from_millis(1_500)).await;

    // Two sessions are allowed here; the third is refused.
    let (_one, _) = w.connect(&u).await;
    let (mut two, _) = w.connect(&u).await;
    let mut third = w.socket().await;
    third.send(json!({ "op": "IDENTIFY", "d": { "token": u.token } })).await;
    assert_eq!(third.close_code().await, 4010);

    // Logging out disconnects the session's sockets.
    let req = Request::post("/api/v1/auth/logout").header(header::COOKIE, &u.cookie).body(Body::empty()).unwrap();
    assert_eq!(w.raw(req).await.0, StatusCode::NO_CONTENT);
    assert_eq!(two.close_code().await, 4004);

    // Shutdown says goodbye and returns.
    let other = w.user("bye").await;
    let (mut last, _) = w.connect(&other).await;
    w.stop.cancel();
    assert_eq!(last.close_code().await, 1001);
    drop(last);
    timeout(Duration::from_secs(20), w.served).await.unwrap().unwrap().unwrap();
}

#[tokio::test]
#[ignore = "needs PostgreSQL and Redis"]
async fn events_follow_permissions() {
    use Method as M;
    let w = world(20_000).await;
    let (owner, bob, eve) = (w.user("own").await, w.user("bob").await, w.user("eve").await);
    let (sid, general, join) = w.server(&owner, &[&bob]).await;
    let (mut o, ready) = w.connect(&owner).await;
    assert_eq!(ready["servers"][0]["id"], sid);
    let (mut b, _) = w.connect(&bob).await;
    let (mut e, _) = w.connect(&eve).await;

    w.say(&owner, &general, "hello").await;
    let (m, _) = b.until("MESSAGE_CREATE", |_| true).await;
    assert_eq!(m["content"], "hello");

    b.send(json!({ "op": "TYPING", "d": { "channel_id": general } })).await;
    o.until("TYPING_START", |d| d["user_id"] == bob.id).await;

    // Hide a new channel from everyone; bob must hear nothing from it.
    let made = w.call(&owner, M::POST, &format!("/servers/{sid}/channels"), Some(json!({ "name": "staff", "kind": 0 }))).await;
    let staff = made["id"].as_str().unwrap().to_owned();
    b.until("CHANNEL_CREATE", |d| d["id"] == staff).await;
    let deny = json!({ "kind": "role", "allow": 0, "deny": 1 });
    w.call(&owner, M::PUT, &format!("/channels/{staff}/overwrites/{sid}"), Some(deny)).await;
    b.until("CHANNEL_PERMISSIONS_UPDATE", |_| true).await;
    w.say(&owner, &staff, "secret").await;
    // A typing attempt on a hidden channel is ignored.
    b.send(json!({ "op": "TYPING", "d": { "channel_id": staff } })).await;
    w.say(&owner, &general, "marker").await;
    let (_, skipped) = b.until("MESSAGE_CREATE", |d| d["content"] == "marker").await;
    assert!(!skipped.iter().any(|f| f.to_string().contains("secret")), "{skipped:?}");
    let (_, seen) = o.until("MESSAGE_CREATE", |d| d["content"] == "marker").await;
    assert!(seen.iter().any(|f| f.to_string().contains("secret")));
    assert!(!seen.iter().any(|f| f["d"]["t"] == "TYPING_START" && f["d"]["d"]["channel_id"] == staff));

    // Granting access takes effect despite the cached decision.
    let allow = json!({ "kind": "member", "allow": 5, "deny": 0 });
    w.call(&owner, M::PUT, &format!("/channels/{staff}/overwrites/{}", bob.id), Some(allow)).await;
    b.until("CHANNEL_PERMISSIONS_UPDATE", |_| true).await;
    w.say(&owner, &staff, "welcome").await;
    b.until("MESSAGE_CREATE", |d| d["content"] == "welcome").await;

    // Joining while connected subscribes at once.
    w.call(&eve, M::POST, &join, None).await;
    e.until("SERVER_CREATE", |d| d["id"] == sid).await;
    o.until("MEMBER_ADD", |d| d["user_id"] == eve.id).await;
    w.say(&owner, &general, "hi eve").await;
    e.until("MESSAGE_CREATE", |d| d["content"] == "hi eve").await;

    // Kicked members stop receiving.
    w.call(&owner, M::DELETE, &format!("/servers/{sid}/members/{}", eve.id), None).await;
    e.until("SERVER_DELETE", |d| d["id"] == sid).await;
    o.until("MEMBER_REMOVE", |d| d["user_id"] == eve.id).await;
    w.say(&owner, &general, "after kick").await;
    o.until("MESSAGE_CREATE", |d| d["content"] == "after kick").await;
    let dm = w.call(&owner, M::PUT, &format!("/users/@me/friends/{}", eve.id), None).await;
    assert_eq!(dm, Value::Null);
    let (_, skipped) = e.until("RELATIONSHIPS_UPDATE", |_| true).await;
    assert!(!skipped.iter().any(|f| f.to_string().contains("after kick")));

    // Direct messages reach both ends and nobody else.
    w.call(&eve, M::PUT, &format!("/users/@me/friends/{}", owner.id), None).await;
    let dm = w.call(&owner, M::POST, "/users/@me/dms", Some(json!({ "recipient_id": eve.id }))).await;
    w.say(&owner, dm["id"].as_str().unwrap(), "private").await;
    e.until("MESSAGE_CREATE", |d| d["content"] == "private").await;
    w.say(&owner, &general, "end").await;
    let (_, skipped) = b.until("MESSAGE_CREATE", |d| d["content"] == "end").await;
    assert!(!skipped.iter().any(|f| f.to_string().contains("private")));

    // An edit does not broadcast the editor's own reaction state or nonce.
    let msgs = format!("/channels/{general}/messages");
    tokio::time::sleep(Duration::from_secs(5)).await;
    let sent = w.call(&owner, M::POST, &msgs, Some(json!({ "content": "v1", "nonce": "abc" }))).await;
    let one = format!("{msgs}/{}", sent["id"].as_str().unwrap());
    w.call(&owner, M::PUT, &format!("{one}/reactions/%F0%9F%91%8D/@me"), None).await;
    w.call(&owner, M::PATCH, &one, Some(json!({ "content": "v2" }))).await;
    let (edit, _) = b.until("MESSAGE_UPDATE", |d| d["content"] == "v2").await;
    assert!(edit.get("reactions").is_none() && edit.get("nonce").is_none(), "{edit}");

    // A stale or forged join event does not subscribe a non-member.
    let forged = json!({ "t": "SERVER_CREATE", "d": { "id": sid } }).to_string();
    w.state.cache.publish(&format!("user:{}", eve.id), forged).await.unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    w.say(&owner, &general, "members only").await;
    w.call(&owner, M::POST, &format!("/servers/{sid}/roles"), Some(json!({ "name": "quiet", "permissions": 0 }))).await;
    b.until("ROLE_CREATE", |_| true).await;
    w.call(&eve, M::PUT, &format!("/users/@me/blocks/{}", bob.id), None).await;
    let (_, skipped) = e.until("RELATIONSHIPS_UPDATE", |_| true).await;
    assert!(!skipped.iter().any(|f| f.to_string().contains("members only") || f["d"]["t"] == "ROLE_CREATE"), "{skipped:?}");

    // Deleting the server reaches members.
    w.call(&owner, M::DELETE, &format!("/servers/{sid}"), None).await;
    b.until("SERVER_DELETE", |d| d["id"] == sid).await;
}

#[tokio::test]
#[ignore = "needs PostgreSQL and Redis"]
async fn presence_lifecycle() {
    let w = world(20_000).await;
    let (a, b, stranger) = (w.user("pa").await, w.user("pb").await, w.user("ps").await);
    w.server(&a, &[&b]).await;
    let (mut watcher, _) = w.connect(&a).await;

    let (mut first, _) = w.connect(&b).await;
    watcher.presence_of(&b, "online").await;
    let (second, _) = w.connect(&b).await;

    first.send(json!({ "op": "PRESENCE_UPDATE", "d": { "status": "dnd" } })).await;
    watcher.presence_of(&b, "dnd").await;
    first.send(json!({ "op": "PRESENCE_UPDATE", "d": { "status": "invisible" } })).await;
    watcher.presence_of(&b, "offline").await;
    first.send(json!({ "op": "PRESENCE_UPDATE", "d": { "status": "idle" } })).await;
    watcher.presence_of(&b, "idle").await;

    let ask = json!({ "op": "REQUEST_PRESENCE", "d": { "user_ids": [b.id, stranger.id] } });
    watcher.send(ask.clone()).await;
    let answer = loop {
        let f = watcher.frame().await;
        if f["op"] == "PRESENCES" {
            break f;
        }
    };
    assert_eq!(answer["d"], json!([{ "user_id": b.id, "status": "idle" }]), "strangers are omitted");

    // Offline only when the last connection goes.
    drop(second);
    tokio::time::sleep(Duration::from_millis(300)).await;
    watcher.send(ask).await;
    let (still, _) = loop {
        let f = watcher.frame().await;
        assert_ne!(f["d"]["d"]["status"], "offline");
        if f["op"] == "PRESENCES" {
            break (f, ());
        }
    };
    assert_eq!(still["d"][0]["status"], "idle");
    drop(first);
    watcher.presence_of(&b, "offline").await;
}

#[tokio::test]
#[ignore = "needs PostgreSQL and Redis"]
async fn silent_clients_and_dead_nodes_expire() {
    let w = world(300).await;
    let (a, b) = (w.user("ta").await, w.user("tb").await);
    w.server(&a, &[&b]).await;

    let (mut watcher, _) = w.connect(&a).await;
    let beat = async {
        loop {
            watcher.send(json!({ "op": "HEARTBEAT" })).await;
            // A node that vanished leaves only an entry that lapses.
            let f = watcher.frame().await;
            if f["d"]["t"] == "PRESENCE_UPDATE" && f["d"]["d"]["user_id"] == b.id {
                return f["d"]["d"]["status"].as_str().unwrap().to_owned();
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    };
    w.state.cache.presence_touch(b.id.parse().unwrap(), "ghost", 600).await.unwrap();
    assert_eq!(timeout(WAIT, beat).await.unwrap(), "offline");

    let (mut mute, _) = w.connect(&b).await;
    assert_eq!(mute.close_code().await, 4009);
}

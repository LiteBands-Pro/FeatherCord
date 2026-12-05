//! End-to-end tests against live PostgreSQL and Redis.
//!   DATABASE_URL=... REDIS_URL=... cargo test -p relay-api -- --ignored
//! Use a disposable database.
use axum::{
    Router,
    body::{Body, to_bytes},
    http::{HeaderMap, Method, Request, StatusCode, header},
};
use relay_api::{AppState, jobs, router};
use relay_common::config::ApiConfig;
use serde_json::{Value, json};
use std::{
    process::Command,
    sync::atomic::{AtomicU16, Ordering},
    time::{SystemTime, UNIX_EPOCH},
};
use tower::ServiceExt;

struct App {
    router: Router,
    state: AppState,
    run: u128,
}

/// Every generator writing to one database needs its own node id.
static NODE: AtomicU16 = AtomicU16::new(1);

async fn app() -> App {
    let run = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos();
    let dir = std::env::temp_dir().join(format!("relay-e2e-{run}"));
    std::fs::create_dir_all(&dir).unwrap();
    let (private, public) = (dir.join("k.pem"), dir.join("k.pub"));
    let openssl = |args: &[&str]| assert!(Command::new("openssl").args(args).status().unwrap().success());
    openssl(&["genpkey", "-algorithm", "ed25519", "-out", private.to_str().unwrap()]);
    openssl(&["pkey", "-in", private.to_str().unwrap(), "-pubout", "-out", public.to_str().unwrap()]);
    let config = ApiConfig {
        database_url: std::env::var("DATABASE_URL").unwrap().into(),
        redis_url: std::env::var("REDIS_URL").unwrap().into(),
        bind: "127.0.0.1:0".parse().unwrap(),
        node_id: NODE.fetch_add(1, Ordering::Relaxed),
        db_max_connections: 8,
        jwt_private_key_path: private.display().to_string(),
        jwt_public_key_path: public.display().to_string(),
        storage_url: format!("file://{}", dir.join("files").display()),
        max_upload_bytes: 8 * 1024 * 1024,
        user_storage_bytes: 15 * 1024 * 1024,
        cookie_secure: true,
        trust_proxy: true,
    };
    let state = AppState::connect(config).await.unwrap();
    relay_db::MIGRATOR.run(&state.db).await.unwrap();
    App { router: router(state.clone()), state, run }
}

struct User {
    id: String,
    token: String,
    cookie: String,
    email: String,
}

impl App {
    async fn raw(&self, req: Request<Body>) -> (StatusCode, HeaderMap, Vec<u8>) {
        let res = self.router.clone().oneshot(req).await.unwrap();
        let (parts, body) = res.into_parts();
        (parts.status, parts.headers, to_bytes(body, usize::MAX).await.unwrap().to_vec())
    }

    async fn call(&self, who: &User, method: Method, path: &str, body: Option<Value>) -> (StatusCode, Value) {
        let req = Request::builder()
            .method(method)
            .uri(format!("/api/v1{path}"))
            .header(header::AUTHORIZATION, format!("Bearer {}", who.token))
            .header(header::CONTENT_TYPE, "application/json")
            .body(body.map_or_else(Body::empty, |b| Body::from(b.to_string())))
            .unwrap();
        let (status, _, bytes) = self.raw(req).await;
        (status, serde_json::from_slice(&bytes).unwrap_or(Value::Null))
    }

    async fn auth(&self, path: &str, ip: &str, cookie: Option<&str>, body: Option<Value>) -> (StatusCode, HeaderMap, Value) {
        let mut req = Request::post(format!("/api/v1/auth/{path}"))
            .header("x-forwarded-for", ip)
            .header(header::CONTENT_TYPE, "application/json");
        if let Some(c) = cookie {
            req = req.header(header::COOKIE, c);
        }
        let req = req.body(body.map_or_else(Body::empty, |b| Body::from(b.to_string()))).unwrap();
        let (status, headers, bytes) = self.raw(req).await;
        (status, headers, serde_json::from_slice(&bytes).unwrap_or(Value::Null))
    }

    async fn user(&self, name: &str) -> User {
        let tag = format!("{name}{}", self.run % 10_000_000_000);
        let email = format!("{tag}@example.com");
        let body = json!({ "username": tag, "email": email, "password": "a long enough password" });
        let (status, headers, v) = self.auth("register", &tag, None, Some(body)).await;
        assert_eq!(status, StatusCode::CREATED, "{v}");
        User {
            id: v["user"]["id"].as_str().unwrap().into(),
            token: v["access_token"].as_str().unwrap().into(),
            cookie: cookie_of(&headers),
            email,
        }
    }

    async fn upload(&self, who: &User, channel: &str, name: &str, data: &[u8]) -> (StatusCode, Value) {
        let mut body = format!(
            "--XX\r\nContent-Disposition: form-data; name=\"file\"; filename=\"{name}\"\r\nContent-Type: image/png\r\n\r\n"
        )
        .into_bytes();
        body.extend_from_slice(data);
        body.extend_from_slice(b"\r\n--XX--\r\n");
        let req = Request::post(format!("/api/v1/channels/{channel}/attachments"))
            .header(header::AUTHORIZATION, format!("Bearer {}", who.token))
            .header(header::CONTENT_TYPE, "multipart/form-data; boundary=XX")
            .body(Body::from(body))
            .unwrap();
        let (status, _, bytes) = self.raw(req).await;
        (status, serde_json::from_slice(&bytes).unwrap_or(Value::Null))
    }

    async fn download(&self, who: &User, id: &str) -> (StatusCode, HeaderMap, Vec<u8>) {
        let req = Request::get(format!("/api/v1/attachments/{id}"))
            .header(header::AUTHORIZATION, format!("Bearer {}", who.token))
            .body(Body::empty())
            .unwrap();
        self.raw(req).await
    }
}

fn cookie_of(h: &HeaderMap) -> String {
    h[header::SET_COOKIE].to_str().unwrap().split(';').next().unwrap().into()
}

fn id(v: &Value) -> String {
    v["id"].as_str().unwrap_or_else(|| panic!("no id in {v}")).into()
}

const OK: StatusCode = StatusCode::OK;
const CREATED: StatusCode = StatusCode::CREATED;
const NONE: StatusCode = StatusCode::NO_CONTENT;
const BAD: StatusCode = StatusCode::BAD_REQUEST;
const UNAUTH: StatusCode = StatusCode::UNAUTHORIZED;
const DENIED: StatusCode = StatusCode::FORBIDDEN;
const MISSING: StatusCode = StatusCode::NOT_FOUND;
const LIMITED: StatusCode = StatusCode::TOO_MANY_REQUESTS;

#[tokio::test]
#[ignore = "needs PostgreSQL and Redis"]
async fn sessions_rotate_and_reuse_revokes() {
    let app = app().await;
    let u = app.user("ses").await;
    assert_eq!(app.call(&u, Method::GET, "/users/@me", None).await.0, OK);

    let login = |pw: &str| json!({ "email": u.email, "password": pw });
    assert_eq!(app.auth("login", &u.email, None, Some(login("wrong password!"))).await.0, UNAUTH);
    let (s, h, _) = app.auth("login", &u.email, None, Some(login("a long enough password"))).await;
    assert_eq!(s, OK);
    let flags = h[header::SET_COOKIE].to_str().unwrap();
    for f in ["HttpOnly", "Secure", "SameSite=Strict", "Path=/api/v1/auth"] {
        assert!(flags.contains(f), "{flags}");
    }

    let (s, h, v) = app.auth("refresh", &u.email, Some(&u.cookie), None).await;
    assert_eq!(s, OK, "{v}");
    let rotated = cookie_of(&h);
    assert_ne!(rotated, u.cookie);
    let fresh = User { token: v["access_token"].as_str().unwrap().into(), id: u.id.clone(), cookie: rotated.clone(), email: u.email.clone() };

    // Replaying the old refresh token kills the whole session, including new tokens.
    assert_eq!(app.auth("refresh", &u.email, Some(&u.cookie), None).await.0, UNAUTH);
    assert_eq!(app.auth("refresh", &u.email, Some(&rotated), None).await.0, UNAUTH);
    assert_eq!(app.call(&fresh, Method::GET, "/users/@me", None).await.0, UNAUTH);

    // A refresh token is not an access token.
    let other = app.user("ses2").await;
    let abuse = User { token: other.cookie.split_once('=').unwrap().1.into(), ..other };
    assert_eq!(app.call(&abuse, Method::GET, "/users/@me", None).await.0, UNAUTH);

    let w = app.user("out").await;
    assert_eq!(app.auth("logout", &w.email, Some(&w.cookie), None).await.0, NONE);
    assert_eq!(app.call(&w, Method::GET, "/users/@me", None).await.0, UNAUTH);

    // Rotating and revoking the same session concurrently never leaves a usable token.
    for i in 0..4 {
        let v = app.user(&format!("race{i}")).await;
        let (_, h, _) = app.auth("refresh", &v.email, Some(&v.cookie), None).await;
        let current = cookie_of(&h);
        let (rotated, _) = tokio::join!(
            app.auth("refresh", &v.email, Some(&current), None),
            app.auth("refresh", &v.email, Some(&v.cookie), None),
        );
        if rotated.0 == OK {
            let next = cookie_of(&rotated.1);
            assert_eq!(app.auth("refresh", &v.email, Some(&next), None).await.0, UNAUTH);
        }
    }

    // Guessing is throttled.
    let mut last = OK;
    for _ in 0..10 {
        last = app.auth("login", "10.9.9.9", None, Some(login("nope nope nope"))).await.0;
    }
    assert_eq!(last, LIMITED);
}

#[tokio::test]
#[ignore = "needs PostgreSQL and Redis"]
async fn guild_permissions_messages_and_files() {
    use Method as M;
    let app = app().await;
    let (owner, bob, eve) = (app.user("own").await, app.user("bob").await, app.user("eve").await);

    let (s, server) = app.call(&owner, M::POST, "/servers", Some(json!({ "name": "Rustaceans" }))).await;
    assert_eq!(s, CREATED, "{server}");
    let sid = id(&server);
    let base = format!("/servers/{sid}");
    assert_eq!(app.call(&eve, M::GET, &base, None).await.0, MISSING);

    let (s, invite) = app.call(&owner, M::POST, &format!("{base}/invites"), Some(json!({ "max_uses": 2 }))).await;
    assert_eq!(s, CREATED, "{invite}");
    let join = format!("/invites/{}/join", invite["code"].as_str().unwrap());
    assert_eq!(app.call(&bob, M::POST, &join, None).await.0, OK);
    assert_eq!(app.call(&bob, M::POST, &join, None).await.0, OK, "rejoin is harmless");

    let (_, detail) = app.call(&bob, M::GET, &base, None).await;
    let general = detail["channels"].as_array().unwrap().iter().find(|c| c["kind"] == 0).map(id).unwrap();
    let chan = format!("/channels/{general}");
    let msgs = format!("{chan}/messages");

    // Members cannot administer.
    assert_eq!(app.call(&bob, M::POST, &format!("{base}/channels"), Some(json!({ "name": "x", "kind": 0 }))).await.0, DENIED);
    assert_eq!(app.call(&bob, M::DELETE, &base, None).await.0, DENIED);

    // Idempotent send, reply, edit, react.
    let first = json!({ "content": "hello", "nonce": "n-1" });
    let (s, m1) = app.call(&bob, M::POST, &msgs, Some(first.clone())).await;
    assert_eq!(s, CREATED, "{m1}");
    let (s, again) = app.call(&bob, M::POST, &msgs, Some(first)).await;
    assert_eq!((s, id(&again)), (OK, id(&m1)));
    let (s, m2) = app.call(&owner, M::POST, &msgs, Some(json!({ "content": "hi", "reply_to_id": id(&m1) }))).await;
    assert_eq!(s, CREATED, "{m2}");
    let one = format!("{msgs}/{}", id(&m1));
    assert_eq!(app.call(&owner, M::PATCH, &one, Some(json!({ "content": "forged" }))).await.0, DENIED);
    assert_eq!(app.call(&bob, M::PATCH, &one, Some(json!({ "content": "hello!" }))).await.0, OK);
    let react = format!("{one}/reactions/%F0%9F%91%8D/@me");
    assert_eq!(app.call(&owner, M::PUT, &react, None).await.0, NONE);
    assert_eq!(app.call(&bob, M::PUT, &react, None).await.0, NONE);
    for junk in ["lol", "%D0%BF%D1%80%D0%B8%D0%B2%D0%B5%D1%82"] {
        assert_eq!(app.call(&bob, M::PUT, &format!("{one}/reactions/{junk}/@me"), None).await.0, BAD);
    }
    assert_eq!(app.call(&bob, M::PUT, &format!("{one}/ack"), None).await.0, NONE);
    let (_, page) = app.call(&bob, M::GET, &format!("{msgs}?limit=10"), None).await;
    assert_eq!(page.as_array().unwrap().len(), 2);
    assert_eq!(page[1]["content"], "hello!");
    assert_eq!(page[1]["reactions"][0]["count"], 2);
    assert_eq!(page[1]["reactions"][0]["me"], true);
    let (_, older) = app.call(&bob, M::GET, &format!("{msgs}?before={}", id(&m2)), None).await;
    assert_eq!(older.as_array().unwrap().len(), 1);

    // Attachments: type comes from bytes, binding is exclusive, outsiders see nothing.
    let png: &[u8] = b"\x89PNG\r\n\x1a\n\0\0\0\rIHDR\0\0\0\x02\0\0\0\x03\x08\x02\0\0\0\0\0\0\0";
    let (s, img) = app.upload(&bob, &general, "../../etc/cat.png", png).await;
    assert_eq!(s, CREATED, "{img}");
    assert_eq!((&img["content_type"], &img["width"], &img["height"], &img["filename"]), (&json!("image/png"), &json!(2), &json!(3), &json!("cat.png")));
    let (_, fake) = app.upload(&bob, &general, "x.png", b"<script>alert(1)</script>").await;
    assert_eq!(fake["content_type"], "application/octet-stream");
    assert_eq!(app.download(&owner, &id(&img)).await.0, MISSING, "unsent upload is private");
    let steal = json!({ "attachment_ids": [id(&img)] });
    assert_eq!(app.call(&owner, M::POST, &msgs, Some(steal.clone())).await.0, BAD);
    let (s, m3) = app.call(&bob, M::POST, &msgs, Some(steal)).await;
    assert_eq!(s, CREATED, "{m3}");
    let (s, h, bytes) = app.download(&owner, &id(&img)).await;
    assert_eq!((s, bytes.as_slice()), (OK, png));
    assert_eq!(h[header::X_CONTENT_TYPE_OPTIONS], "nosniff");
    assert_eq!(app.download(&eve, &id(&img)).await.0, MISSING);
    // Multi-part upload, and the size cap.
    let big = vec![7u8; 6 * 1024 * 1024];
    let (s, large) = app.upload(&owner, &general, "big.bin", &big).await;
    assert_eq!(s, CREATED, "{large}");
    assert_eq!(app.download(&owner, &id(&large)).await.2.len(), big.len());
    assert_eq!(app.upload(&owner, &general, "huge.bin", &vec![1u8; 8 * 1024 * 1024 + 1]).await.0, StatusCode::PAYLOAD_TOO_LARGE);
    assert_eq!(app.call(&bob, M::DELETE, &format!("{msgs}/{}", id(&m3)), None).await.0, NONE);
    assert_eq!(app.download(&owner, &id(&img)).await.0, MISSING);
    jobs::sweep(&app.state).await.unwrap();
    // The owner has 6 MiB stored; the next 8 MiB fits, anything after exceeds 15 MiB.
    let eight = vec![2u8; 8 * 1024 * 1024];
    assert_eq!(app.upload(&owner, &general, "a.bin", &eight).await.0, CREATED);
    assert_eq!(app.upload(&owner, &general, "b.bin", &eight).await.0, StatusCode::PAYLOAD_TOO_LARGE);

    // An empty topic clears it; NUL is rejected cleanly.
    assert_eq!(app.call(&owner, M::PATCH, &chan, Some(json!({ "topic": "rules" }))).await.1["topic"], "rules");
    assert_eq!(app.call(&owner, M::PATCH, &chan, Some(json!({ "topic": "" }))).await.1["topic"], Value::Null);
    let nul = json!({ "theme": "amoled", "layout": "compact", "preferred_status": 0, "custom_status": "a\0b" });
    assert_eq!(app.call(&owner, M::PUT, "/users/@me/settings", Some(nul)).await.0, BAD);

    // Roles and hierarchy.
    let new_role = |name: &str, bits: i64| json!({ "name": name, "permissions": bits });
    let manage_roles = 1 << 5;
    let (kick, ban, admin) = (1i64 << 7, 1i64 << 8, 1i64 << 14);
    let (s, high) = app.call(&owner, M::POST, &format!("{base}/roles"), Some(new_role("lead", manage_roles | kick))).await;
    assert_eq!(s, CREATED, "{high}");
    let bob_roles = format!("{base}/members/{}/roles", bob.id);
    assert_eq!(app.call(&owner, M::PUT, &format!("{bob_roles}/{}", id(&high)), None).await.0, NONE);
    let (_, low) = app.call(&owner, M::POST, &format!("{base}/roles"), Some(new_role("helper", 0))).await;
    let low_path = format!("{base}/roles/{}", id(&low));
    let high_path = format!("{base}/roles/{}", id(&high));
    assert_eq!(app.call(&bob, M::PATCH, &low_path, Some(json!({ "permissions": kick }))).await.0, OK);
    assert_eq!(app.call(&bob, M::PATCH, &low_path, Some(json!({ "permissions": admin }))).await.0, DENIED);
    assert_eq!(app.call(&bob, M::PATCH, &low_path, Some(json!({ "permissions": ban }))).await.0, DENIED);
    assert_eq!(app.call(&bob, M::PATCH, &high_path, Some(json!({ "name": "boss" }))).await.0, DENIED);
    assert_eq!(app.call(&bob, M::PATCH, &low_path, Some(json!({ "position": 99 }))).await.0, DENIED);
    assert_eq!(app.call(&bob, M::DELETE, &format!("{base}/members/{}", owner.id), None).await.0, DENIED);
    let (_, trap) = app.call(&owner, M::POST, &format!("{base}/roles"), Some(new_role("trap", admin))).await;
    assert_eq!(app.call(&bob, M::PUT, &format!("{bob_roles}/{}", id(&trap)), None).await.0, DENIED);

    // Channel overwrites: hide from @everyone, then re-open for one member.
    let ow = format!("{chan}/overwrites/{sid}");
    assert_eq!(app.call(&owner, M::PUT, &ow, Some(json!({ "kind": "role", "allow": 0, "deny": 1 }))).await.0, NONE);
    assert_eq!(app.call(&bob, M::GET, &msgs, None).await.0, MISSING);
    let (_, hidden) = app.call(&bob, M::GET, &base, None).await;
    assert!(!hidden["channels"].as_array().unwrap().iter().any(|c| id(c) == general));
    assert_eq!(app.call(&owner, M::PUT, &format!("{chan}/overwrites/{}", bob.id), Some(json!({ "kind": "member", "allow": 5, "deny": 0 }))).await.0, NONE);
    assert_eq!(app.call(&bob, M::GET, &msgs, None).await.0, OK);
    assert_eq!(app.call(&bob, M::POST, &msgs, Some(json!({ "content": "still talking" }))).await.0, CREATED);
    assert_eq!(app.call(&owner, M::DELETE, &ow, None).await.0, NONE);

    // A role that opens a private channel cannot be self-assigned by someone shut out of it.
    let (_, secret) = app.call(&owner, M::POST, &format!("{base}/channels"), Some(json!({ "name": "secret", "kind": 0 }))).await;
    let secret = format!("/channels/{}", id(&secret));
    let (_, key) = app.call(&owner, M::POST, &format!("{base}/roles"), Some(new_role("keyholder", 0))).await;
    for (target, allow, deny) in [(sid.clone(), 0, 1), (id(&key), 1, 0)] {
        let body = json!({ "kind": "role", "allow": allow, "deny": deny });
        assert_eq!(app.call(&owner, M::PUT, &format!("{secret}/overwrites/{target}"), Some(body)).await.0, NONE);
    }
    assert_eq!(app.call(&bob, M::PUT, &format!("{bob_roles}/{}", id(&key)), None).await.0, DENIED);
    assert_eq!(app.call(&bob, M::GET, &format!("{secret}/messages"), None).await.0, MISSING);

    // Leaving and rejoining does not shed a restriction.
    let (_, pass) = app.call(&owner, M::POST, &format!("{base}/invites"), Some(json!({}))).await;
    let pass = format!("/invites/{}/join", pass["code"].as_str().unwrap());
    let mute = json!({ "kind": "member", "allow": 0, "deny": 2 });
    assert_eq!(app.call(&owner, M::PUT, &format!("{chan}/overwrites/{}", bob.id), Some(mute)).await.0, NONE);
    assert_eq!(app.call(&bob, M::DELETE, &format!("{base}/members/{}", bob.id), None).await.0, NONE);
    assert_eq!(app.call(&bob, M::POST, &pass, None).await.0, OK);
    assert_eq!(app.call(&bob, M::POST, &msgs, Some(json!({ "content": "back" }))).await.0, DENIED);

    // Ban removes and blocks rejoining; the unused invite slot stays usable for others.
    assert_eq!(app.call(&owner, M::PUT, &format!("{base}/bans/{}", bob.id), Some(json!({}))).await.0, NONE);
    assert_eq!(app.call(&bob, M::GET, &msgs, None).await.0, MISSING);
    assert_eq!(app.call(&bob, M::POST, &join, None).await.0, DENIED);
    assert_eq!(app.call(&eve, M::POST, &join, None).await.0, OK);
    let late = app.user("late").await;
    assert_eq!(app.call(&late, M::POST, &join, None).await.0, MISSING, "invite exhausted");
    assert_eq!(app.call(&owner, M::DELETE, &format!("{base}/members/{}", owner.id), None).await.0, DENIED);
    assert_eq!(app.call(&owner, M::DELETE, &base, None).await.0, NONE);
    jobs::sweep(&app.state).await.unwrap();
}

#[tokio::test]
#[ignore = "needs PostgreSQL and Redis"]
async fn direct_messages_friends_and_blocks() {
    use Method as M;
    let app = app().await;
    let (a, b, c) = (app.user("dma").await, app.user("dmb").await, app.user("dmc").await);
    let open = |to: &User| Some(json!({ "recipient_id": to.id }));
    assert_eq!(app.call(&a, M::POST, "/users/@me/dms", open(&b)).await.0, DENIED, "strangers");

    let friend = |x: &User| format!("/users/@me/friends/{}", x.id);
    assert_eq!(app.call(&a, M::PUT, &friend(&b), None).await.0, NONE);
    assert_eq!(app.call(&a, M::PUT, &friend(&b), None).await.0, NONE);
    let (_, r) = app.call(&a, M::GET, "/users/@me/relationships", None).await;
    assert_eq!(r[0]["kind"], "outgoing", "cannot accept your own request");
    assert_eq!(app.call(&b, M::PUT, &friend(&a), None).await.0, NONE);

    let (x, y) = tokio::join!(
        app.call(&a, M::POST, "/users/@me/dms", open(&b)),
        app.call(&b, M::POST, "/users/@me/dms", open(&a)),
    );
    assert_eq!((x.0, y.0), (OK, OK), "{} {}", x.1, y.1);
    assert_eq!(id(&x.1), id(&y.1), "one channel per pair");
    let msgs = format!("/channels/{}/messages", id(&x.1));
    assert_eq!(app.call(&a, M::POST, &msgs, Some(json!({ "content": "psst" }))).await.0, CREATED);
    assert_eq!(app.call(&c, M::GET, &msgs, None).await.0, MISSING);

    assert_eq!(app.call(&b, M::PUT, &format!("/users/@me/blocks/{}", a.id), None).await.0, NONE);
    assert_eq!(app.call(&a, M::POST, &msgs, Some(json!({ "content": "hey?" }))).await.0, DENIED);
    assert_eq!(app.call(&a, M::GET, &msgs, None).await.0, OK, "history stays readable");
    assert_eq!(app.call(&a, M::PUT, &friend(&b), None).await.0, DENIED);

    assert_eq!(app.call(&a, M::PUT, &friend(&c), None).await.0, NONE);
    assert_eq!(app.call(&c, M::PUT, &friend(&a), None).await.0, NONE);
    let group = |ids: Vec<&str>| Some(json!({ "recipient_ids": ids, "name": "crew" }));
    assert_eq!(app.call(&a, M::POST, "/users/@me/group-dms", group(vec![&b.id])).await.0, DENIED);
    let (s, g) = app.call(&a, M::POST, "/users/@me/group-dms", group(vec![&c.id])).await;
    assert_eq!(s, CREATED, "{g}");
    let gid = id(&g);
    assert_eq!(app.call(&a, M::DELETE, &format!("/channels/{gid}/recipients/@me"), None).await.0, NONE);
    assert_eq!(app.call(&a, M::GET, &format!("/channels/{gid}/messages"), None).await.0, MISSING);
    assert_eq!(app.call(&c, M::DELETE, &format!("/channels/{gid}/recipients/@me"), None).await.0, NONE);

    let settings = |theme: &str| Some(json!({ "theme": theme, "layout": "compact", "preferred_status": 2, "custom_status": null }));
    assert_eq!(app.call(&a, M::PUT, "/users/@me/settings", settings("amoled")).await.0, NONE);
    assert_eq!(app.call(&a, M::PUT, "/users/@me/settings", settings("neon")).await.0, BAD);
}

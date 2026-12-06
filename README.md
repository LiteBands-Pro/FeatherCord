# FeatherCord
FeatherCord is a fast, memory-efficient Discord client built from scratch in Rust. Designed for low-end hardware and power users tired of Electron bloat, it delivers instant startup, native performance, and a fraction of the RAM usage of the official client.

## Status

The code here is a self-hosted chat platform with its own server and protocol (crates are
named `relay-*`). It does not connect to Discord.

| Milestone | State |
|---|---|
| 1. Workspace and database schema | done |
| 2. Auth, permissions and REST API | done |
| 3. WebSocket gateway and Redis pub/sub | done |
| 4. Leptos frontend | scaffold only |
| 5. WebRTC voice and screen share | not started |

## Running the API

Needs stable Rust 1.94+, Docker (or PostgreSQL 15+ and Redis) and OpenSSL.

```sh
docker compose up -d
cp .env.example .env
./scripts/gen-keys.sh
SQLX_OFFLINE=true cargo run -p relay-api    # applies migrations on start
curl http://127.0.0.1:3000/api/v1/health
```

## Running the gateway

```sh
NODE_ID=1 cargo run -p relay-gateway     # ws://127.0.0.1:3001/gateway
```

Frames are JSON `{"op", "d"}`: `HELLO` -> `IDENTIFY{token}` -> `READY`, then `DISPATCH` events,
`HEARTBEAT` every `heartbeat_interval_ms`. There is no resume: after a disconnect, identify again
and refetch what you display over REST. Close codes are listed in `crates/protocol/src/gateway.rs`.
Measured with release builds: about 22 KiB of RAM per idle connection (5,100 connections: 127 MiB).

## Tests

```sh
SQLX_OFFLINE=true cargo test
# End to end, against a disposable database:
DATABASE_URL=postgres://relay:relay@127.0.0.1:5432/relay \
REDIS_URL=redis://127.0.0.1:6379 \
cargo test -p relay-api -- --ignored
```

After changing any SQL query, refresh the offline cache with
`cargo sqlx prepare --workspace -- --all-targets` and commit `.sqlx/`.

## API

All routes are under `/api/v1`; see `services/api/src/routes/mod.rs`. Access tokens go in
`Authorization: Bearer`; the refresh token is an `HttpOnly` cookie.

## Known limits

- Gateway events are best effort; a lost one is repaired by periodic reconciliation or a forced resync.
- Roles are dropped when a member leaves; channel restrictions on the member are kept.
- Two simultaneous refreshes with the same token count as reuse and end the session, so a
  client must serialise them.
- On S3, add a lifecycle rule that expires incomplete multipart uploads.
- Not built yet: custom emoji, threads, mentions, pins, audit log, account deletion,
  email verification and password reset.

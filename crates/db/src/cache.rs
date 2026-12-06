//! Redis: rate limits, session revocation and event publication.
use fred::{clients::{Pool, SubscriberClient}, prelude::*, types::SetOptions};
use secrecy::{ExposeSecret, SecretString};

#[derive(Clone)]
pub struct Cache(Pool);

/// Atomic fixed window: returns 0 if allowed, otherwise milliseconds until reset.
const RATE_LIMIT: &str = r"
local n = redis.call('INCR', KEYS[1])
if n == 1 then redis.call('PEXPIRE', KEYS[1], ARGV[2]) end
if n > tonumber(ARGV[1]) then return math.max(redis.call('PTTL', KEYS[1]), 1) end
return 0";

// Presence scripts use the Redis clock, so gateway nodes need not agree on time.
// They touch two keys, so they assume a single Redis primary rather than Cluster.
const ONLINE: &str = "presence-online";
macro_rules! script {
    ($body:literal) => {
        concat!("local t = redis.call('TIME') local now = t[1] * 1000 + math.floor(t[2] / 1000)\n", $body)
    };
}
const TOUCH: &str = script!(r"
redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', now)
local before = redis.call('ZCARD', KEYS[1])
redis.call('ZADD', KEYS[1], now + ARGV[2], ARGV[1])
redis.call('PEXPIRE', KEYS[1], ARGV[2])
redis.call('ZADD', KEYS[2], now + ARGV[2], ARGV[3])
if before == 0 then return 1 end return 0");
const DROP: &str = script!(r"
redis.call('ZREM', KEYS[1], ARGV[1])
redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', now)
if redis.call('ZCARD', KEYS[1]) > 0 then return 0 end
return redis.call('ZREM', KEYS[2], ARGV[2])");
const REAP: &str = script!(r"
local gone = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', now, 'LIMIT', 0, 100)
if #gone > 0 then redis.call('ZREM', KEYS[1], unpack(gone)) end
return gone");
const CONNECTED: &str = script!(r"
local out = {}
for i, key in ipairs(KEYS) do out[i] = redis.call('ZCOUNT', key, now, '+inf') end
return out");

impl Cache {
    /// A dedicated subscriber connection that restores its subscriptions after reconnecting.
    pub async fn subscriber(url: &SecretString) -> Result<SubscriberClient, fred::error::Error> {
        let client = Builder::from_config(Config::from_url(url.expose_secret())?)
            .with_performance_config(|p| {
                p.broadcast_channel_capacity = 8192;
                p.default_command_timeout = std::time::Duration::from_secs(5);
            })
            .set_policy(ReconnectPolicy::new_exponential(0, 100, 5_000, 2))
            .build_subscriber_client()?;
        client.init().await?;
        drop(client.manage_subscriptions());
        Ok(client)
    }

    pub async fn connect(url: &SecretString) -> Result<Self, fred::error::Error> {
        let config = Config::from_url(url.expose_secret())?;
        let pool = Builder::from_config(config)
            .with_performance_config(|p| p.default_command_timeout = std::time::Duration::from_secs(2))
            .set_policy(ReconnectPolicy::new_exponential(0, 100, 5_000, 2))
            .build_pool(4)?;
        pool.init().await?;
        Ok(Self(pool))
    }

    pub async fn rate_limit(&self, key: &str, limit: u32, window_ms: u64) -> Result<u64, fred::error::Error> {
        self.0.eval(RATE_LIMIT, vec![format!("rl:{key}")], vec![i64::from(limit), window_ms as i64]).await
    }

    pub async fn revoke_session(&self, sid: i64, ttl_secs: u64) -> Result<(), fred::error::Error> {
        self.0.set(format!("revoked:{sid}"), 1, Some(Expiration::EX(ttl_secs as i64)), None, false).await
    }

    pub async fn is_revoked(&self, sid: i64) -> Result<bool, fred::error::Error> {
        self.0.exists(format!("revoked:{sid}")).await
    }

    /// Registers one live connection. `true` if the user had none before.
    pub async fn presence_touch(&self, user: i64, conn: &str, ttl_ms: u64) -> Result<bool, fred::error::Error> {
        let keys = vec![format!("presence:{user}"), ONLINE.to_owned()];
        let args = vec![conn.to_owned(), ttl_ms.to_string(), user.to_string()];
        let first: i64 = self.0.eval(TOUCH, keys, args).await?;
        Ok(first == 1)
    }

    /// Removes one connection. `true` if that took the user offline.
    pub async fn presence_drop(&self, user: i64, conn: &str) -> Result<bool, fred::error::Error> {
        let keys = vec![format!("presence:{user}"), ONLINE.to_owned()];
        let args = vec![conn.to_owned(), user.to_string()];
        let last: i64 = self.0.eval(DROP, keys, args).await?;
        Ok(last == 1)
    }

    /// Users whose connections all lapsed without a clean disconnect (a node died).
    /// Each is returned to exactly one caller.
    pub async fn presence_reap(&self) -> Result<Vec<i64>, fred::error::Error> {
        self.0.eval(REAP, vec![ONLINE], Vec::<String>::new()).await
    }

    /// Returns a reaped user to the index so the next sweep tries again.
    pub async fn presence_requeue(&self, user: i64) -> Result<(), fred::error::Error> {
        self.0.zadd(ONLINE, Some(SetOptions::NX), None, false, false, (0.0, user)).await
    }

    pub async fn connected(&self, users: &[i64]) -> Result<Vec<bool>, fred::error::Error> {
        if users.is_empty() {
            return Ok(Vec::new());
        }
        let keys: Vec<String> = users.iter().map(|u| format!("presence:{u}")).collect();
        let flags: Vec<i64> = self.0.eval(CONNECTED, keys, Vec::<String>::new()).await?;
        Ok(flags.into_iter().map(|f| f > 0).collect())
    }

    pub async fn publish(&self, topic: &str, payload: String) -> Result<(), fred::error::Error> {
        self.0.next().publish(topic, payload).await
    }
}

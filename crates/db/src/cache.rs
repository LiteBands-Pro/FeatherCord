//! Redis: rate limits, session revocation and event publication.
use fred::{clients::Pool, prelude::*};
use secrecy::{ExposeSecret, SecretString};

#[derive(Clone)]
pub struct Cache(Pool);

/// Atomic fixed window: returns 0 if allowed, otherwise milliseconds until reset.
const RATE_LIMIT: &str = r"
local n = redis.call('INCR', KEYS[1])
if n == 1 then redis.call('PEXPIRE', KEYS[1], ARGV[2]) end
if n > tonumber(ARGV[1]) then return math.max(redis.call('PTTL', KEYS[1]), 1) end
return 0";

impl Cache {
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

    pub async fn publish(&self, topic: &str, payload: String) -> Result<(), fred::error::Error> {
        self.0.next().publish(topic, payload).await
    }
}

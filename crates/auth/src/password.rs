use anyhow::{Result, anyhow};
use argon2::{
    Argon2,
    password_hash::{PasswordHasher, PasswordVerifier, phc::PasswordHash},
};
use secrecy::{ExposeSecret, SecretString};
use std::sync::Arc;
use tokio::sync::Semaphore;

/// Each Argon2id hash allocates about 19 MiB, so concurrency is capped to bound peak RAM.
#[derive(Clone)]
pub struct Passwords {
    permits: Arc<Semaphore>,
    /// Verified against when the account does not exist, to level response timing.
    dummy: Arc<str>,
}

fn hash_blocking(password: &str) -> Result<String> {
    Argon2::default()
        .hash_password(password.as_bytes())
        .map(|h: PasswordHash| h.to_string())
        .map_err(|e| anyhow!("password hashing failed: {e}"))
}

impl Passwords {
    pub fn new(max_concurrent: usize) -> Result<Self> {
        Ok(Self {
            permits: Arc::new(Semaphore::new(max_concurrent.max(1))),
            dummy: hash_blocking("timing-equaliser")?.into(),
        })
    }

    async fn run<T: Send + 'static>(&self, f: impl FnOnce() -> T + Send + 'static) -> Result<T> {
        let permit = self.permits.clone().acquire_owned().await?;
        Ok(tokio::task::spawn_blocking(move || {
            let _permit = permit;
            f()
        })
        .await?)
    }

    pub async fn hash(&self, password: SecretString) -> Result<String> {
        self.run(move || hash_blocking(password.expose_secret())).await?
    }

    /// `stored = None` does the same work and always returns `false`.
    pub async fn verify(&self, password: SecretString, stored: Option<String>) -> Result<bool> {
        let dummy = self.dummy.clone();
        self.run(move || {
            let exists = stored.is_some();
            let phc = stored.as_deref().unwrap_or(&dummy);
            let ok = PasswordHash::new(phc).is_ok_and(|h| {
                Argon2::default()
                    .verify_password(password.expose_secret().as_bytes(), &h)
                    .is_ok()
            });
            ok && exists
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn round_trip() {
        let p = Passwords::new(2).unwrap();
        let h = p.hash("correct horse battery".to_string().into()).await.unwrap();
        assert!(h.starts_with("$argon2id$"));
        let check = |pw: &str, h: Option<String>| p.verify(pw.to_string().into(), h);
        assert!(check("correct horse battery", Some(h.clone())).await.unwrap());
        assert!(!check("wrong", Some(h)).await.unwrap());
        assert!(!check("timing-equaliser", None).await.unwrap());
    }
}

use anyhow::{Context, Result, bail};
use jsonwebtoken::{Algorithm, DecodingKey, EncodingKey, Header, Validation};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::time::Duration;

const ISSUER: &str = "relay";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum TokenKind {
    Access,
    Refresh,
}

impl TokenKind {
    pub const fn ttl(self) -> Duration {
        match self {
            Self::Access => Duration::from_secs(15 * 60),
            Self::Refresh => Duration::from_secs(30 * 24 * 60 * 60),
        }
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Claims {
    /// User id.
    pub sub: i64,
    /// Session (refresh token family) id, used for revocation.
    pub sid: i64,
    /// Unique per token.
    pub jti: i64,
    pub kind: TokenKind,
    pub iss: String,
    pub iat: u64,
    pub exp: u64,
}

pub struct Keys {
    /// Absent in services that only verify.
    encoding: Option<EncodingKey>,
    decoding: DecodingKey,
}

impl Keys {
    pub fn from_ed_pem(private: &[u8], public: &[u8]) -> Result<Self> {
        Ok(Self {
            encoding: Some(EncodingKey::from_ed_pem(private).context("bad Ed25519 private key")?),
            ..Self::verifier(public)?
        })
    }

    pub fn verifier(public: &[u8]) -> Result<Self> {
        Ok(Self {
            encoding: None,
            decoding: DecodingKey::from_ed_pem(public).context("bad Ed25519 public key")?,
        })
    }

    pub fn issue(&self, kind: TokenKind, sub: i64, sid: i64, jti: i64) -> Result<String> {
        let iat = jsonwebtoken::get_current_timestamp();
        let claims = Claims {
            sub,
            sid,
            jti,
            kind,
            iss: ISSUER.into(),
            iat,
            exp: iat + kind.ttl().as_secs(),
        };
        let key = self.encoding.as_ref().context("these keys can only verify")?;
        Ok(jsonwebtoken::encode(&Header::new(Algorithm::EdDSA), &claims, key)?)
    }

    pub fn verify(&self, expected: TokenKind, token: &str) -> Result<Claims> {
        let mut v = Validation::new(Algorithm::EdDSA);
        v.set_issuer(&[ISSUER]);
        v.set_required_spec_claims(&["exp", "iss"]);
        v.leeway = 5;
        let claims = jsonwebtoken::decode::<Claims>(token, &self.decoding, &v)?.claims;
        if claims.kind != expected {
            bail!("wrong token kind");
        }
        Ok(claims)
    }
}

/// Only this digest of a refresh token is stored.
pub fn token_digest(token: &str) -> [u8; 32] {
    Sha256::digest(token.as_bytes()).into()
}

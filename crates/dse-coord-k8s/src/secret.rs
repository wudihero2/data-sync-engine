//! Shared secret handling and Kubernetes `Secret`-backed [`SecretProvider`].
//!
//! - [`SharedSecret`] wraps the internal RPC Bearer secret, redacting it in `Debug`/`Display`
//!   so it is never accidentally logged, and compares candidate tokens in constant time
//!   (via SHA-256 digest + `subtle::ConstantTimeEq`, avoiding both content and length timing leaks).
//! - [`K8sSecretProvider`] resolves references against Kubernetes `core/v1 Secret` objects via
//!   `kube-rs` so pods can load the internal RPC shared secret from a Kubernetes Secret.

use async_trait::async_trait;
use dse_core::traits::SecretProvider;
use dse_core::{Error, Result};
use k8s_openapi::api::core::v1::Secret as K8sSecret;
use kube::{Api, Client};
use sha2::{Digest, Sha256};
use std::fmt;
use subtle::ConstantTimeEq;

/// Constant-time, redacted wrapper for the cluster-internal RPC Bearer secret.
#[derive(Clone)]
pub struct SharedSecret {
    raw: String,
    digest: [u8; 32],
}

impl SharedSecret {
    /// Wrap a non-empty secret string. Leading/trailing ASCII whitespace is rejected/trimmed
    /// only at resolution time; an empty or whitespace-only secret is rejected.
    pub fn new(raw: String) -> Result<Self> {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Err(Error::InvalidInput(
                "internal RPC shared secret must not be empty".into(),
            ));
        }
        let owned = trimmed.to_string();
        let digest: [u8; 32] = Sha256::digest(owned.as_bytes()).into();
        Ok(Self { raw: owned, digest })
    }

    /// Borrow the raw secret strictly for constructing outbound `Authorization: Bearer` headers.
    /// Callers MUST NEVER log this value.
    pub(crate) fn as_bearer_token(&self) -> &str {
        &self.raw
    }

    /// Compare a candidate Bearer token against this secret in constant time (both value and
    /// length are hidden by comparing 32-byte SHA-256 digests with `subtle::ConstantTimeEq`).
    pub fn constant_time_eq(&self, candidate: &str) -> bool {
        let cand_digest: [u8; 32] = Sha256::digest(candidate.as_bytes()).into();
        bool::from(self.digest.ct_eq(&cand_digest))
    }
}

impl fmt::Debug for SharedSecret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SharedSecret(<redacted>)")
    }
}

impl fmt::Display for SharedSecret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("<redacted>")
    }
}

/// [`SecretProvider`] reading values from Kubernetes `core/v1 Secret` objects via `kube-rs`.
///
/// Supported reference formats:
/// - `k8s:<namespace>/<secret-name>/<key>`
/// - `<namespace>/<secret-name>/<key>`
/// - `k8s:<secret-name>/<key>` or `<secret-name>/<key>` (uses `default_namespace`)
#[derive(Clone)]
pub struct K8sSecretProvider {
    client: Client,
    default_namespace: String,
}

impl K8sSecretProvider {
    pub fn new(client: Client, default_namespace: impl Into<String>) -> Self {
        Self {
            client,
            default_namespace: default_namespace.into(),
        }
    }

    fn parse_ref<'a>(&'a self, reference: &'a str) -> Result<(&'a str, &'a str, &'a str)> {
        let stripped = reference.strip_prefix("k8s:").unwrap_or(reference).trim();
        let parts: Vec<&str> = stripped.split('/').filter(|p| !p.is_empty()).collect();
        match parts.as_slice() {
            [ns, name, key] => Ok((*ns, *name, *key)),
            [name, key] => Ok((self.default_namespace.as_str(), *name, *key)),
            _ => Err(Error::InvalidInput(
                "invalid Kubernetes secret reference; expected '[k8s:][namespace/]secret-name/key'"
                    .into(),
            )),
        }
    }
}

#[async_trait]
impl SecretProvider for K8sSecretProvider {
    async fn resolve(&self, reference: &str) -> Result<String> {
        let (ns, name, key) = self.parse_ref(reference)?;
        let api = Api::<K8sSecret>::namespaced(self.client.clone(), ns);
        let Some(secret) = api.get_opt(name).await.map_err(|e| {
            Error::Backend(format!(
                "kubernetes secret lookup failed for '{ns}/{name}': {e}"
            ))
        })?
        else {
            return Err(Error::NotFound);
        };

        if let Some(bytes) = secret.data.as_ref().and_then(|d| d.get(key)) {
            let val = std::str::from_utf8(&bytes.0)
                .map_err(|_| {
                    Error::InvalidInput(format!(
                        "kubernetes secret '{ns}/{name}' key '{key}' is not valid UTF-8"
                    ))
                })?
                .trim()
                .to_string();
            if val.is_empty() {
                return Err(Error::InvalidInput(format!(
                    "kubernetes secret '{ns}/{name}' key '{key}' is empty"
                )));
            }
            return Ok(val);
        }

        if let Some(val) = secret.string_data.as_ref().and_then(|d| d.get(key)) {
            let trimmed = val.trim().to_string();
            if trimmed.is_empty() {
                return Err(Error::InvalidInput(format!(
                    "kubernetes secret '{ns}/{name}' key '{key}' is empty"
                )));
            }
            return Ok(trimmed);
        }

        Err(Error::NotFound)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shared_secret_redacts_debug_display_and_compares_in_constant_time() {
        let s = SharedSecret::new("super-secret-rpc-token-123".into()).unwrap();
        assert!(s.constant_time_eq("super-secret-rpc-token-123"));
        assert!(!s.constant_time_eq("super-secret-rpc-token-124"));
        assert!(!s.constant_time_eq("short"));
        assert!(!s.constant_time_eq(""));

        let dbg = format!("{s:?}");
        let disp = format!("{s}");
        assert!(!dbg.contains("super-secret"));
        assert!(!disp.contains("super-secret"));
        assert!(dbg.contains("<redacted>"));
        assert_eq!(disp, "<redacted>");

        assert!(SharedSecret::new("   ".into()).is_err());
    }
}

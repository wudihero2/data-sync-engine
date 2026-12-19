//! Secret providers (`env:`, `file:`, and prefix-chained resolution).
//!
//! Security guarantees:
//! - Secret values are held in [`SecretString`] (zeroized on drop) and never appear in `Debug`,
//!   `Display`, logs, or error messages.
//! - Secret references are validated against the same strict `secret_ref` syntax enforced by
//!   `dse-server` (ASCII identifier/path chars only, no whitespace, no inline `password=`/`secret=`,
//!   no `..` path traversal).
//! - [`FileSecretProvider`] checks Unix file permissions (rejecting group/world permissions by
//!   default) and automatically re-reads mounted Kubernetes secrets whenever mtime or size changes.

use async_trait::async_trait;
use dse_core::traits::SecretProvider;
use dse_core::{Error, Result};
use std::collections::HashMap;
use std::fmt;
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;
use std::time::SystemTime;
use tokio::sync::RwLock;
use zeroize::Zeroize;

/// Redacted secret wrapper that zeroizes its memory on drop and never exposes plaintext through
/// `Debug` or `Display`.
#[derive(Clone, PartialEq, Eq)]
pub struct SecretString(String);

impl SecretString {
    pub fn new(value: impl Into<String>) -> Self {
        Self(value.into())
    }

    /// Explicitly access the plaintext secret at the point of use (e.g. HMAC signing or SMTP auth).
    pub fn expose(&self) -> &str {
        &self.0
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

impl Drop for SecretString {
    fn drop(&mut self) {
        self.0.zeroize();
    }
}

impl fmt::Debug for SecretString {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("<redacted>")
    }
}

impl fmt::Display for SecretString {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("<redacted>")
    }
}

/// Validate a `secret_ref` string using the same hygiene rules as `dse-server`.
///
/// Rejects raw passwords, whitespace, inline `password=`/`secret=`, path traversal (`..`),
/// overly long values (>128 bytes), and unexpected characters.
pub fn validate_secret_ref(reference: &str) -> Result<&str> {
    let sref = reference.trim();
    if sref.is_empty() {
        return Err(Error::InvalidInput(
            "secret_ref (secret reference) is required".into(),
        ));
    }
    let lower_ref = sref.to_ascii_lowercase();
    if sref.len() > 128
        || sref.bytes().any(|b| b.is_ascii_whitespace())
        || lower_ref.contains("password=")
        || lower_ref.contains("secret=")
        || sref.contains("..")
        || !sref
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.' | b'/' | b':'))
    {
        return Err(Error::InvalidInput(
            "secret_ref must be a SecretProvider reference (e.g. env:DSE_ORACLE_PASS or file:/run/secrets/oracle), never a raw password".into(),
        ));
    }
    Ok(sref)
}

fn validate_env_name(name: &str) -> Result<&str> {
    let mut bytes = name.bytes();
    let Some(first) = bytes.next() else {
        return Err(Error::InvalidInput("empty env secret name".into()));
    };
    if !(first.is_ascii_alphabetic() || first == b'_')
        || !bytes.all(|b| b.is_ascii_alphanumeric() || b == b'_')
    {
        return Err(Error::InvalidInput(format!(
            "invalid env variable name '{name}' in secret reference"
        )));
    }
    Ok(name)
}

type EnvLookupFn = Arc<dyn Fn(&str) -> Option<String> + Send + Sync>;

/// Prefix of an environment secret that may be set to an empty string (for example the
/// password of a passwordless Doris user). `env:` rejects empty values.
pub const ENV_ALLOW_EMPTY_PREFIX: &str = "env-allow-empty:";

/// Resolves secrets referenced as `env:<VAR_NAME>` (must be non-empty) or
/// `env-allow-empty:<VAR_NAME>` (may be empty). An unset variable is [`Error::NotFound`].
#[derive(Clone)]
pub struct EnvSecretProvider {
    lookup: EnvLookupFn,
}

impl Default for EnvSecretProvider {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Debug for EnvSecretProvider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EnvSecretProvider").finish_non_exhaustive()
    }
}

impl EnvSecretProvider {
    /// Create a provider backed by process environment variables (`std::env::var`).
    pub fn new() -> Self {
        Self {
            lookup: Arc::new(|name| std::env::var(name).ok()),
        }
    }

    /// Create a provider backed by a custom lookup closure (safe for concurrent unit tests
    /// without mutating global process environment).
    pub fn with_lookup<F>(lookup: F) -> Self
    where
        F: Fn(&str) -> Option<String> + Send + Sync + 'static,
    {
        Self {
            lookup: Arc::new(lookup),
        }
    }

    pub async fn resolve_secret(&self, reference: &str) -> Result<SecretString> {
        let sref = validate_secret_ref(reference)?;
        let (raw_name, allow_empty) = match sref.strip_prefix(ENV_ALLOW_EMPTY_PREFIX) {
            Some(name) => (name, true),
            None => (
                sref.strip_prefix("env:").ok_or_else(|| {
                    Error::InvalidInput(format!(
                        "env secret provider requires 'env:' prefix (got '{sref}')"
                    ))
                })?,
                false,
            ),
        };
        let var_name = validate_env_name(raw_name)?;
        match (self.lookup)(var_name) {
            Some(v) if allow_empty || !v.is_empty() => Ok(SecretString::new(v)),
            Some(_) => Err(Error::InvalidInput(format!(
                "environment secret '{var_name}' is empty"
            ))),
            None => Err(Error::NotFound),
        }
    }
}

#[async_trait]
impl SecretProvider for EnvSecretProvider {
    async fn resolve(&self, reference: &str) -> Result<String> {
        Ok(self.resolve_secret(reference).await?.expose().to_string())
    }
}

#[derive(Clone)]
struct CachedFileSecret {
    modified: Option<SystemTime>,
    len: u64,
    value: SecretString,
}

/// Resolves secrets from mounted files (`file:/path/to/secret`, or bare paths under an optional
/// `base_dir` for Kubernetes Secret volume mounts).
///
/// Re-reads the file whenever its modification time or byte length changes, trims trailing
/// newlines, and verifies Unix file permissions.
#[derive(Clone)]
pub struct FileSecretProvider {
    base_dir: Option<PathBuf>,
    enforce_permissions: bool,
    allow_group_read: bool,
    cache: Arc<RwLock<HashMap<PathBuf, CachedFileSecret>>>,
}

impl Default for FileSecretProvider {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Debug for FileSecretProvider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FileSecretProvider")
            .field("base_dir", &self.base_dir)
            .field("enforce_permissions", &self.enforce_permissions)
            .field("allow_group_read", &self.allow_group_read)
            .finish_non_exhaustive()
    }
}

impl FileSecretProvider {
    /// Strict provider resolving `file:/abs/path` with `0o077` permission check (owner-only).
    pub fn new() -> Self {
        Self {
            base_dir: None,
            enforce_permissions: true,
            allow_group_read: false,
            cache: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    /// Restrict relative or bare references (e.g. `file:oracle/mfga` or `oracle/mfga`) under
    /// `base_dir` (such as `/var/run/secrets/dse`).
    pub fn with_base_dir(mut self, dir: impl Into<PathBuf>) -> Self {
        self.base_dir = Some(dir.into());
        self
    }

    /// Allow group-readable (`0o040`) mounted Kubernetes secret files when pods share an `fsGroup`,
    /// while still forbidding group-write/exec and all world permissions (`0o037`).
    pub fn with_allow_group_read(mut self, allow: bool) -> Self {
        self.allow_group_read = allow;
        self
    }

    /// Toggle Unix permission enforcement (enabled by default).
    pub fn with_enforce_permissions(mut self, enforce: bool) -> Self {
        self.enforce_permissions = enforce;
        self
    }

    fn resolve_path(&self, sref: &str) -> Result<PathBuf> {
        let raw_path = if let Some(rest) = sref.strip_prefix("file:") {
            rest
        } else if self.base_dir.is_some() && !sref.contains(':') {
            sref
        } else {
            return Err(Error::InvalidInput(format!(
                "file secret provider requires 'file:' prefix (got '{sref}')"
            )));
        };

        if raw_path.is_empty() {
            return Err(Error::InvalidInput("empty file secret path".into()));
        }

        let candidate = Path::new(raw_path);
        for comp in candidate.components() {
            if matches!(comp, Component::ParentDir) {
                return Err(Error::InvalidInput(format!(
                    "path traversal is forbidden in secret reference '{sref}'"
                )));
            }
        }

        if candidate.is_absolute() {
            Ok(candidate.to_path_buf())
        } else if let Some(base) = &self.base_dir {
            Ok(base.join(candidate))
        } else {
            Err(Error::InvalidInput(format!(
                "relative file secret path '{sref}' requires an absolute path or configured base_dir"
            )))
        }
    }

    fn check_permissions(&self, path: &Path, meta: &std::fs::Metadata) -> Result<()> {
        if !self.enforce_permissions {
            return Ok(());
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = meta.permissions().mode() & 0o777;
            let forbidden_mask = if self.allow_group_read { 0o037 } else { 0o077 };
            if mode & forbidden_mask != 0 {
                return Err(Error::InvalidInput(format!(
                    "secret file '{}' has overly permissive mode {:04o} (expected owner-only, e.g. 0400 or 0600)",
                    path.display(),
                    mode
                )));
            }
        }
        #[cfg(not(unix))]
        {
            let _ = (path, meta);
        }
        Ok(())
    }

    pub async fn resolve_secret(&self, reference: &str) -> Result<SecretString> {
        let sref = validate_secret_ref(reference)?;
        let path = self.resolve_path(sref)?;

        let meta = tokio::fs::metadata(&path).await.map_err(|e| {
            if e.kind() == std::io::ErrorKind::NotFound {
                Error::NotFound
            } else {
                Error::Backend(format!(
                    "failed to stat secret file '{}': {e}",
                    path.display()
                ))
            }
        })?;

        if !meta.is_file() {
            return Err(Error::InvalidInput(format!(
                "secret path '{}' is not a regular file",
                path.display()
            )));
        }
        self.check_permissions(&path, &meta)?;

        let modified = meta.modified().ok();
        let len = meta.len();

        // Fast path: return cached secret if file metadata is unchanged.
        {
            let guard = self.cache.read().await;
            if let Some(entry) = guard.get(&path)
                && entry.modified.is_some()
                && entry.modified == modified
                && entry.len == len
            {
                return Ok(entry.value.clone());
            }
        }

        // Slow path: (re)read file and update cache.
        let mut raw = tokio::fs::read_to_string(&path).await.map_err(|e| {
            Error::Backend(format!(
                "failed to read secret file '{}': {e}",
                path.display()
            ))
        })?;
        while raw.ends_with('\n') || raw.ends_with('\r') {
            raw.pop();
        }
        if raw.is_empty() {
            return Err(Error::InvalidInput(format!(
                "secret file '{}' is empty",
                path.display()
            )));
        }

        let secret = SecretString::new(raw);
        let mut guard = self.cache.write().await;
        guard.insert(
            path,
            CachedFileSecret {
                modified,
                len,
                value: secret.clone(),
            },
        );
        Ok(secret)
    }
}

#[async_trait]
impl SecretProvider for FileSecretProvider {
    async fn resolve(&self, reference: &str) -> Result<String> {
        Ok(self.resolve_secret(reference).await?.expose().to_string())
    }
}

struct ChainEntry {
    prefix: String,
    provider: Arc<dyn SecretProvider>,
}

/// Prefix-routed chain of [`SecretProvider`] implementations.
///
/// Providers are checked in registration order:
/// - Entries with a non-empty `prefix` (e.g. `"env:"`, `"file:"`) match references starting with
///   that prefix.
/// - Entries with an empty `prefix` (`""`) act as ordered fallbacks for bare references (such as
///   Kubernetes secret mount keys like `oracle/mfga`).
#[derive(Clone, Default)]
pub struct ChainSecretProvider {
    entries: Vec<Arc<ChainEntry>>,
}

impl fmt::Debug for ChainSecretProvider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let prefixes: Vec<&str> = self.entries.iter().map(|e| e.prefix.as_str()).collect();
        f.debug_struct("ChainSecretProvider")
            .field("prefixes", &prefixes)
            .finish()
    }
}

impl ChainSecretProvider {
    pub fn new() -> Self {
        Self::default()
    }

    /// Standard chain supporting `env:`, `env-allow-empty:` and `file:` references.
    pub fn default_standard() -> Self {
        let env = Arc::new(EnvSecretProvider::new());
        Self::new()
            .with_prefix("env:", Arc::clone(&env) as Arc<dyn SecretProvider>)
            .with_prefix(ENV_ALLOW_EMPTY_PREFIX, env)
            .with_prefix("file:", Arc::new(FileSecretProvider::new()))
    }

    /// Standard chain supporting `env:`, `file:`, and bare K8s secret mount keys under `secrets_dir`.
    pub fn with_k8s_secrets_dir(secrets_dir: impl Into<PathBuf>) -> Self {
        let file = Arc::new(
            FileSecretProvider::new()
                .with_base_dir(secrets_dir)
                .with_allow_group_read(true),
        );
        let env = Arc::new(EnvSecretProvider::new());
        Self::new()
            .with_prefix("env:", Arc::clone(&env) as Arc<dyn SecretProvider>)
            .with_prefix(ENV_ALLOW_EMPTY_PREFIX, env)
            .with_prefix("file:", Arc::clone(&file) as Arc<dyn SecretProvider>)
            .with_fallback(file)
    }

    /// Register a provider for references matching `prefix` (e.g. `"env:"`, `"file:"`).
    pub fn with_prefix(
        mut self,
        prefix: impl Into<String>,
        provider: Arc<dyn SecretProvider>,
    ) -> Self {
        self.entries.push(Arc::new(ChainEntry {
            prefix: prefix.into(),
            provider,
        }));
        self
    }

    /// Register a fallback provider tried in order when no explicit prefix matches.
    pub fn with_fallback(self, provider: Arc<dyn SecretProvider>) -> Self {
        self.with_prefix("", provider)
    }

    pub async fn resolve_secret(&self, reference: &str) -> Result<SecretString> {
        let value = self.resolve(reference).await?;
        Ok(SecretString::new(value))
    }
}

#[async_trait]
impl SecretProvider for ChainSecretProvider {
    async fn resolve(&self, reference: &str) -> Result<String> {
        let sref = validate_secret_ref(reference)?;
        let mut matched_any = false;
        let mut last_not_found = false;

        for entry in &self.entries {
            let matches = if entry.prefix.is_empty() {
                !sref.contains(':')
            } else {
                sref.starts_with(&entry.prefix)
            };
            if !matches {
                continue;
            }
            matched_any = true;
            match entry.provider.resolve(sref).await {
                Ok(val) => return Ok(val),
                Err(Error::NotFound) => {
                    last_not_found = true;
                    continue;
                }
                Err(e) => return Err(e),
            }
        }

        if last_not_found {
            Err(Error::NotFound)
        } else if !matched_any {
            Err(Error::InvalidInput(format!(
                "no SecretProvider registered for reference '{sref}'"
            )))
        } else {
            Err(Error::NotFound)
        }
    }
}

#[cfg(test)]
mod allow_empty_tests {
    use super::*;

    fn provider() -> EnvSecretProvider {
        EnvSecretProvider::with_lookup(|name| match name {
            "DSE_DORIS_PASSWORD" => Some(String::new()),
            "DSE_SET" => Some("s3cr3t".into()),
            _ => None,
        })
    }

    #[tokio::test]
    async fn passwordless_doris_user_is_accepted_only_with_allow_empty() {
        let p = provider();
        assert_eq!(
            p.resolve("env-allow-empty:DSE_DORIS_PASSWORD")
                .await
                .unwrap(),
            ""
        );
        assert!(matches!(
            p.resolve("env:DSE_DORIS_PASSWORD").await,
            Err(Error::InvalidInput(_))
        ));
        assert_eq!(
            p.resolve("env-allow-empty:DSE_SET").await.unwrap(),
            "s3cr3t"
        );
        assert!(matches!(
            p.resolve("env-allow-empty:DSE_UNSET").await,
            Err(Error::NotFound)
        ));
        // The worker's config validation accepts the reference.
        validate_secret_ref("env-allow-empty:DSE_DORIS_PASSWORD").unwrap();
    }

    #[tokio::test]
    async fn standard_chains_route_allow_empty_references() {
        let chain = ChainSecretProvider::new()
            .with_prefix("env:", Arc::new(provider()))
            .with_prefix(ENV_ALLOW_EMPTY_PREFIX, Arc::new(provider()));
        assert_eq!(
            chain
                .resolve("env-allow-empty:DSE_DORIS_PASSWORD")
                .await
                .unwrap(),
            ""
        );
        for chain in [
            ChainSecretProvider::default_standard(),
            ChainSecretProvider::with_k8s_secrets_dir("/nonexistent"),
        ] {
            assert!(
                format!("{chain:?}").contains(ENV_ALLOW_EMPTY_PREFIX),
                "{chain:?}"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    #[test]
    fn secret_string_redacts_debug_and_display() {
        let s = SecretString::new("super-secret-value-123");
        assert_eq!(format!("{s:?}"), "<redacted>");
        assert_eq!(format!("{s}"), "<redacted>");
        assert_eq!(s.expose(), "super-secret-value-123");
    }

    #[test]
    fn validate_secret_ref_matches_server_rules() {
        assert!(validate_secret_ref("env:DSE_ORACLE_PASS").is_ok());
        assert!(validate_secret_ref("file:/run/secrets/oracle_mfga").is_ok());
        assert!(validate_secret_ref("oracle/mfga").is_ok());

        assert!(validate_secret_ref("").is_err());
        assert!(validate_secret_ref("password=abc").is_err());
        assert!(validate_secret_ref("env:MY SECRET").is_err());
        assert!(validate_secret_ref("file:/run/../etc/passwd").is_err());
        assert!(validate_secret_ref("raw$password!").is_err());
    }

    #[tokio::test]
    async fn env_secret_provider_resolves_and_redacts_debug() {
        let env = EnvSecretProvider::with_lookup(|k| match k {
            "DSE_TEST_SECRET" => Some("s3cr3t!".into()),
            "DSE_EMPTY" => Some(String::new()),
            _ => None,
        });
        assert!(!format!("{env:?}").contains("s3cr3t!"));

        assert_eq!(env.resolve("env:DSE_TEST_SECRET").await.unwrap(), "s3cr3t!");
        assert!(matches!(
            env.resolve("env:DSE_MISSING").await,
            Err(Error::NotFound)
        ));
        assert!(matches!(
            env.resolve("env:DSE_EMPTY").await,
            Err(Error::InvalidInput(_))
        ));
        assert!(matches!(
            env.resolve("file:/tmp/x").await,
            Err(Error::InvalidInput(_))
        ));
    }

    #[tokio::test]
    async fn file_secret_provider_checks_permissions_and_reloads_on_change() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db_pass");
        std::fs::write(&path, "first-secret\n").unwrap();

        let provider = FileSecretProvider::new();
        let uri = format!("file:{}", path.display());

        // Overly permissive mode (0o644) must be rejected
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).unwrap();
        let err = provider.resolve(&uri).await.unwrap_err().to_string();
        assert!(err.contains("permissive mode"), "unexpected error: {err}");
        assert!(!err.contains("first-secret"));

        // Owner-only mode (0o600) succeeds and trims trailing newline
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        assert_eq!(provider.resolve(&uri).await.unwrap(), "first-secret");
        assert!(!format!("{provider:?}").contains("first-secret"));

        // Update file content (different length + new mtime) -> re-read automatically
        std::fs::write(&path, "rotated-second-secret\n").unwrap();
        assert_eq!(
            provider.resolve(&uri).await.unwrap(),
            "rotated-second-secret"
        );
    }

    #[tokio::test]
    async fn chain_secret_provider_routes_by_prefix_and_fallback() {
        let dir = tempfile::tempdir().unwrap();
        let k8s_path = dir.path().join("oracle_pass");
        std::fs::write(&k8s_path, "from-k8s-mount\n").unwrap();
        std::fs::set_permissions(&k8s_path, std::fs::Permissions::from_mode(0o400)).unwrap();

        let env = Arc::new(EnvSecretProvider::with_lookup(|k| {
            (k == "WEBHOOK_KEY").then(|| "from-env".into())
        }));
        let file = Arc::new(FileSecretProvider::new().with_base_dir(dir.path()));

        let chain = ChainSecretProvider::new()
            .with_prefix("env:", env)
            .with_prefix("file:", Arc::clone(&file) as Arc<dyn SecretProvider>)
            .with_fallback(file);

        assert_eq!(chain.resolve("env:WEBHOOK_KEY").await.unwrap(), "from-env");
        assert_eq!(
            chain
                .resolve(&format!("file:{}", k8s_path.display()))
                .await
                .unwrap(),
            "from-k8s-mount"
        );
        assert_eq!(
            chain.resolve("oracle_pass").await.unwrap(),
            "from-k8s-mount"
        );
        assert!(matches!(
            chain.resolve("vault:unsupported").await,
            Err(Error::InvalidInput(_))
        ));
    }
}

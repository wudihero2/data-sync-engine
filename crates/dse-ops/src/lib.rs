//! `dse-ops` — Operational secrets, alert catalogue, and notification delivery for
//! `data-sync-engine`.
//!
//! Provides:
//! - [`SecretProvider`] implementations: [`EnvSecretProvider`] (`env:NAME`),
//!   [`FileSecretProvider`] (`file:/path`, with Unix permission enforcement and automatic reload
//!   on change for mounted Kubernetes secrets), and [`ChainSecretProvider`]
//! - [`AlertKind`] / [`AlertEvent`] / [`AlertSeverity`] / [`AlertLang`] bilingual (`zh-TW` / `en`)
//!   alert catalogue with stable codes `DSE-001` through `DSE-011`
//! - [`WebhookNotifier`] (JSON POST with HMAC-SHA256 `X-Dse-Signature`), [`SmtpNotifier`]
//!   (`lettre`, STARTTLS by default, secrets resolved through [`SecretProvider`]),
//!   [`GuardedNotifier`] (severity filter, retry with exponential backoff, deduplication window,
//!   per-channel rate limiting), and [`FanOutNotifier`]

pub mod catalogue;
pub mod notify;
pub mod secrets;

pub use catalogue::{
    AlertCatalogueEntry, AlertContext, AlertEvent, AlertKind, AlertLang, AlertSeverity,
    EXPORTED_METRICS, PROMETHEUS_ALERTS, PrometheusAlert, catalogue_entries,
};
pub use notify::{
    ChannelDeliveryReport, DeliveryOutcome, DeliveryPolicy, FanOutNotifier, GuardedNotifier,
    RichNotifier, SmtpConfig, SmtpNotifier, SmtpTlsMode, WEBHOOK_CODE_HEADER,
    WEBHOOK_SEVERITY_HEADER, WEBHOOK_SIG_HEADER, WEBHOOK_TS_HEADER, WebhookConfig, WebhookNotifier,
    WebhookPayloadFormat, compute_webhook_signature, format_teams_payload,
    verify_webhook_signature,
};
pub use secrets::{
    ChainSecretProvider, ENV_ALLOW_EMPTY_PREFIX, EnvSecretProvider, FileSecretProvider,
    SecretString, validate_secret_ref,
};

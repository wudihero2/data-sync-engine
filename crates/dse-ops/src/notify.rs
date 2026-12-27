//! Notification channels (`WebhookNotifier`, `SmtpNotifier`), reliability wrapper
//! (`GuardedNotifier` with retry/backoff, dedup window, and per-channel rate limiting),
//! and `FanOutNotifier`.
//!
//! All implementations also implement [`dse_core::traits::Notifier`] without modifying the core
//! trait, while supporting full severity/code/metadata delivery through [`RichNotifier`] and
//! [`AlertEvent`].

use crate::catalogue::{AlertEvent, AlertSeverity};
use crate::secrets::validate_secret_ref;
use async_trait::async_trait;
use chrono::Utc;
use dse_core::traits::{Notifier, SecretProvider};
use dse_core::{Error, Result};
use hmac::{Hmac, Mac};
use lettre::message::header::{ContentType, HeaderName, HeaderValue};
use lettre::message::{Mailbox, Message};
use lettre::transport::smtp::authentication::Credentials;
use lettre::{AsyncSmtpTransport, AsyncTransport, Tokio1Executor};
use serde::{Deserialize, Serialize};
use sha2::Sha256;
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::fmt;
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, Instant};
use subtle::ConstantTimeEq;

type HmacSha256 = Hmac<Sha256>;

pub const WEBHOOK_SIG_HEADER: &str = "x-dse-signature";
pub const WEBHOOK_TS_HEADER: &str = "x-dse-timestamp";
pub const WEBHOOK_CODE_HEADER: &str = "x-dse-alert-code";
pub const WEBHOOK_SEVERITY_HEADER: &str = "x-dse-severity";

/// Outcome of delivering an [`AlertEvent`] through a guarded channel.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeliveryOutcome {
    Sent { attempts: u32 },
    Deduplicated,
    RateLimited,
    FilteredBySeverity,
}

/// Rich async notification contract carrying structured [`AlertEvent`] (including severity).
#[async_trait]
pub trait RichNotifier: Send + Sync {
    fn channel_name(&self) -> &str;
    async fn send_alert(&self, event: &AlertEvent) -> Result<DeliveryOutcome>;
}

/// Compute `sha256=<hex>` HMAC signature over `"{timestamp}.{body}"`.
pub fn compute_webhook_signature(secret: &str, timestamp: i64, body: &[u8]) -> Result<String> {
    let mut mac = HmacSha256::new_from_slice(secret.as_bytes())
        .map_err(|e| Error::Backend(format!("hmac init failed: {e}")))?;
    mac.update(timestamp.to_string().as_bytes());
    mac.update(b".");
    mac.update(body);
    let tag = mac.finalize().into_bytes();
    Ok(format!("sha256={}", hex::encode(tag)))
}

/// Constant-time verification helper for webhook receivers checking `X-Dse-Signature`.
pub fn verify_webhook_signature(
    secret: &str,
    timestamp: i64,
    body: &[u8],
    signature_header: &str,
) -> bool {
    let Ok(expected) = compute_webhook_signature(secret, timestamp, body) else {
        return false;
    };
    let a = expected.as_bytes();
    let b = signature_header.trim().as_bytes();
    a.len() == b.len() && bool::from(a.ct_eq(b))
}

// ---------------------------------------------------------------------------
// 1. Generic Webhook Notifier
// ---------------------------------------------------------------------------

#[derive(Clone, Serialize, Deserialize)]
pub struct WebhookConfig {
    pub name: String,
    pub url: String,
    /// Optional `SecretProvider` reference for HMAC-SHA256 signing (`X-Dse-Signature`).
    #[serde(default)]
    pub secret_ref: Option<String>,
    #[serde(default = "default_webhook_timeout_ms")]
    pub timeout_ms: u64,
    #[serde(default)]
    pub extra_headers: BTreeMap<String, String>,
}

fn default_webhook_timeout_ms() -> u64 {
    10_000
}

impl fmt::Debug for WebhookConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WebhookConfig")
            .field("name", &self.name)
            .field("url", &self.url)
            .field("secret_ref", &self.secret_ref)
            .field("timeout_ms", &self.timeout_ms)
            .finish()
    }
}

impl WebhookConfig {
    pub fn validate(&self) -> Result<()> {
        if self.name.trim().is_empty() {
            return Err(Error::InvalidInput("webhook name is required".into()));
        }
        let url = self.url.trim();
        if !(url.starts_with("http://") || url.starts_with("https://")) {
            return Err(Error::InvalidInput(
                "webhook url must start with http:// or https://".into(),
            ));
        }
        if url.contains('@') {
            return Err(Error::InvalidInput(
                "webhook url must not contain embedded credentials; use secret_ref".into(),
            ));
        }
        if let Some(ref sref) = self.secret_ref
            && !sref.trim().is_empty()
        {
            validate_secret_ref(sref)?;
        }
        Ok(())
    }
}

/// JSON payload format for [`WebhookNotifier`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WebhookPayloadFormat {
    /// Raw serialized [`AlertEvent`] JSON (default).
    #[default]
    Generic,
    /// Microsoft Teams Incoming Webhook / Workflows Adaptive Card (`message` + `attachments`).
    Teams,
}

/// Format an [`AlertEvent`] as a Microsoft Teams Adaptive Card webhook payload.
pub fn format_teams_payload(event: &AlertEvent) -> serde_json::Value {
    let accent = match event.severity {
        AlertSeverity::Critical => "Attention",
        AlertSeverity::Warning => "Warning",
        AlertSeverity::Info => "Accent",
    };
    let mut facts = vec![
        serde_json::json!({ "title": "Code", "value": event.code }),
        serde_json::json!({ "title": "Severity", "value": event.severity.as_str() }),
        serde_json::json!({
            "title": "Table",
            "value": event.table.as_deref().unwrap_or("-")
        }),
        serde_json::json!({ "title": "Time", "value": event.occurred_at.to_rfc3339() }),
    ];
    for (k, v) in &event.metadata {
        facts.push(serde_json::json!({ "title": k, "value": v }));
    }
    serde_json::json!({
        "type": "message",
        "attachments": [
            {
                "contentType": "application/vnd.microsoft.card.adaptive",
                "contentUrl": serde_json::Value::Null,
                "content": {
                    "$schema": "http://adaptivecards.io/schemas/adaptive-card.json",
                    "type": "AdaptiveCard",
                    "version": "1.4",
                    "body": [
                        {
                            "type": "TextBlock",
                            "size": "Medium",
                            "weight": "Bolder",
                            "color": accent,
                            "wrap": true,
                            "text": format!(
                                "[{}] {}",
                                event.severity.as_str().to_ascii_uppercase(),
                                event.subject
                            )
                        },
                        {
                            "type": "FactSet",
                            "facts": facts
                        },
                        {
                            "type": "TextBlock",
                            "wrap": true,
                            "text": event.message
                        }
                    ]
                }
            }
        ]
    })
}

#[derive(Clone)]
pub struct WebhookNotifier {
    cfg: WebhookConfig,
    payload_format: WebhookPayloadFormat,
    secrets: Arc<dyn SecretProvider>,
    client: reqwest::Client,
}

impl fmt::Debug for WebhookNotifier {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WebhookNotifier")
            .field("cfg", &self.cfg)
            .field("payload_format", &self.payload_format)
            .finish()
    }
}

impl WebhookNotifier {
    pub fn new(cfg: WebhookConfig, secrets: Arc<dyn SecretProvider>) -> Result<Self> {
        cfg.validate()?;
        let timeout = Duration::from_millis(cfg.timeout_ms.max(500));
        let client = reqwest::Client::builder()
            .timeout(timeout)
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|e| Error::Backend(format!("failed to build webhook http client: {e}")))?;
        Ok(Self {
            cfg,
            payload_format: WebhookPayloadFormat::Generic,
            secrets,
            client,
        })
    }

    pub fn with_payload_format(mut self, payload_format: WebhookPayloadFormat) -> Self {
        self.payload_format = payload_format;
        self
    }

    pub fn payload_format(&self) -> WebhookPayloadFormat {
        self.payload_format
    }

    pub fn encode_payload(&self, event: &AlertEvent) -> Result<Vec<u8>> {
        match self.payload_format {
            WebhookPayloadFormat::Generic => serde_json::to_vec(event)
                .map_err(|e| Error::Backend(format!("failed to encode webhook JSON: {e}"))),
            WebhookPayloadFormat::Teams => serde_json::to_vec(&format_teams_payload(event))
                .map_err(|e| Error::Backend(format!("failed to encode teams webhook JSON: {e}"))),
        }
    }
}

#[async_trait]
impl RichNotifier for WebhookNotifier {
    fn channel_name(&self) -> &str {
        &self.cfg.name
    }

    async fn send_alert(&self, event: &AlertEvent) -> Result<DeliveryOutcome> {
        let body = self.encode_payload(event)?;
        let ts = Utc::now().timestamp();

        let mut req = self
            .client
            .post(self.cfg.url.trim())
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .header(WEBHOOK_TS_HEADER, ts.to_string())
            .header(WEBHOOK_CODE_HEADER, &event.code)
            .header(WEBHOOK_SEVERITY_HEADER, event.severity.as_str());

        for (k, v) in &self.cfg.extra_headers {
            req = req.header(k, v);
        }

        if let Some(ref sref) = self.cfg.secret_ref {
            let trimmed = sref.trim();
            if !trimmed.is_empty() {
                let secret = self.secrets.resolve(trimmed).await?;
                let sig = compute_webhook_signature(&secret, ts, &body)?;
                req = req.header(WEBHOOK_SIG_HEADER, sig);
            }
        }

        let resp = req.body(body).send().await.map_err(|e| {
            Error::Backend(format!("webhook '{}' request failed: {e}", self.cfg.name))
        })?;

        if !resp.status().is_success() {
            return Err(Error::Backend(format!(
                "webhook '{}' returned HTTP {}",
                self.cfg.name,
                resp.status().as_u16()
            )));
        }
        Ok(DeliveryOutcome::Sent { attempts: 1 })
    }
}

#[async_trait]
impl Notifier for WebhookNotifier {
    async fn notify(&self, subject: &str, message: &str) -> Result<()> {
        let event = AlertEvent::custom("DSE-GENERIC", AlertSeverity::Warning, subject, message);
        self.send_alert(&event).await.map(|_| ())
    }
}

// ---------------------------------------------------------------------------
// 2. SMTP Email Notifier (lettre, STARTTLS, secret via SecretProvider)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SmtpTlsMode {
    /// Enforce STARTTLS upgrade (default for production SMTP relays).
    #[default]
    StartTls,
    /// Plain TCP without TLS — intended only for localhost/intranet test relays.
    None,
}

impl SmtpTlsMode {
    pub fn parse(s: &str) -> Result<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "starttls" | "tls" => Ok(Self::StartTls),
            "none" | "plain" => Ok(Self::None),
            other => Err(Error::InvalidInput(format!(
                "invalid smtp tls mode '{other}' (expected 'starttls' or 'none')"
            ))),
        }
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::StartTls => "starttls",
            Self::None => "none",
        }
    }
}

#[derive(Clone, Serialize, Deserialize)]
pub struct SmtpConfig {
    pub name: String,
    pub host: String,
    pub port: u16,
    #[serde(default)]
    pub username: Option<String>,
    /// SecretProvider reference for SMTP password; plaintext passwords are never stored here.
    #[serde(default)]
    pub password_secret_ref: Option<String>,
    pub from: String,
    pub to: Vec<String>,
    #[serde(default)]
    pub tls: SmtpTlsMode,
    #[serde(default = "default_smtp_timeout_ms")]
    pub timeout_ms: u64,
}

fn default_smtp_timeout_ms() -> u64 {
    15_000
}

impl fmt::Debug for SmtpConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SmtpConfig")
            .field("name", &self.name)
            .field("host", &self.host)
            .field("port", &self.port)
            .field("username", &self.username)
            .field("password_secret_ref", &self.password_secret_ref)
            .field("from", &self.from)
            .field("to", &self.to)
            .field("tls", &self.tls)
            .finish()
    }
}

impl SmtpConfig {
    pub fn validate(&self) -> Result<()> {
        if self.name.trim().is_empty() {
            return Err(Error::InvalidInput("smtp channel name is required".into()));
        }
        if self.host.trim().is_empty() {
            return Err(Error::InvalidInput("smtp host is required".into()));
        }
        if self.port == 0 {
            return Err(Error::InvalidInput("smtp port must be > 0".into()));
        }
        self.from
            .trim()
            .parse::<Mailbox>()
            .map_err(|e| Error::InvalidInput(format!("invalid smtp from address: {e}")))?;
        if self.to.is_empty() {
            return Err(Error::InvalidInput(
                "at least one smtp recipient is required".into(),
            ));
        }
        for rcpt in &self.to {
            rcpt.trim().parse::<Mailbox>().map_err(|e| {
                Error::InvalidInput(format!("invalid smtp recipient '{rcpt}': {e}"))
            })?;
        }
        if let Some(ref sref) = self.password_secret_ref
            && !sref.trim().is_empty()
        {
            validate_secret_ref(sref)?;
            if self
                .username
                .as_deref()
                .map(str::trim)
                .unwrap_or("")
                .is_empty()
            {
                return Err(Error::InvalidInput(
                    "smtp username is required when password_secret_ref is set".into(),
                ));
            }
        }
        Ok(())
    }
}

#[derive(Clone)]
pub struct SmtpNotifier {
    cfg: SmtpConfig,
    secrets: Arc<dyn SecretProvider>,
}

impl fmt::Debug for SmtpNotifier {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SmtpNotifier")
            .field("cfg", &self.cfg)
            .finish()
    }
}

impl SmtpNotifier {
    pub fn new(cfg: SmtpConfig, secrets: Arc<dyn SecretProvider>) -> Result<Self> {
        cfg.validate()?;
        Ok(Self { cfg, secrets })
    }

    fn build_message(&self, event: &AlertEvent) -> Result<Message> {
        let from: Mailbox = self
            .cfg
            .from
            .trim()
            .parse()
            .map_err(|e| Error::InvalidInput(format!("invalid smtp from: {e}")))?;
        let mut builder = Message::builder()
            .from(from)
            .subject(format!(
                "[{}] {}",
                event.severity.as_str().to_ascii_uppercase(),
                event.subject
            ))
            .header(ContentType::TEXT_PLAIN)
            .raw_header(HeaderValue::new(
                HeaderName::new_from_ascii_str("X-Dse-Alert-Code"),
                event.code.clone(),
            ))
            .raw_header(HeaderValue::new(
                HeaderName::new_from_ascii_str("X-Dse-Severity"),
                event.severity.as_str().to_string(),
            ));

        for rcpt in &self.cfg.to {
            let mbox: Mailbox = rcpt
                .trim()
                .parse()
                .map_err(|e| Error::InvalidInput(format!("invalid smtp recipient: {e}")))?;
            builder = builder.to(mbox);
        }

        let body = format!(
            "Code: {}\nSeverity: {}\nTable: {}\nTime: {}\n\n{}\n",
            event.code,
            event.severity.as_str(),
            event.table.as_deref().unwrap_or("-"),
            event.occurred_at.to_rfc3339(),
            event.message
        );
        builder
            .body(body)
            .map_err(|e| Error::Backend(format!("failed to construct email message: {e}")))
    }

    async fn build_transport(&self) -> Result<AsyncSmtpTransport<Tokio1Executor>> {
        let timeout = Duration::from_millis(self.cfg.timeout_ms.max(500));
        let mut builder = match self.cfg.tls {
            SmtpTlsMode::StartTls => {
                AsyncSmtpTransport::<Tokio1Executor>::starttls_relay(self.cfg.host.trim())
                    .map_err(|e| Error::Backend(format!("smtp starttls init failed: {e}")))?
                    .port(self.cfg.port)
                    .timeout(Some(timeout))
            }
            SmtpTlsMode::None => {
                AsyncSmtpTransport::<Tokio1Executor>::builder_dangerous(self.cfg.host.trim())
                    .port(self.cfg.port)
                    .timeout(Some(timeout))
            }
        };

        if let (Some(user), Some(sref)) = (
            self.cfg.username.as_deref().map(str::trim),
            self.cfg.password_secret_ref.as_deref().map(str::trim),
        ) && !user.is_empty()
            && !sref.is_empty()
        {
            let pass = self.secrets.resolve(sref).await?;
            builder = builder.credentials(Credentials::new(user.to_string(), pass));
        }

        Ok(builder.build())
    }
}

#[async_trait]
impl RichNotifier for SmtpNotifier {
    fn channel_name(&self) -> &str {
        &self.cfg.name
    }

    async fn send_alert(&self, event: &AlertEvent) -> Result<DeliveryOutcome> {
        let email = self.build_message(event)?;
        let transport = self.build_transport().await?;
        transport
            .send(email)
            .await
            .map_err(|e| Error::Backend(format!("smtp '{}' send failed: {e}", self.cfg.name)))?;
        Ok(DeliveryOutcome::Sent { attempts: 1 })
    }
}

#[async_trait]
impl Notifier for SmtpNotifier {
    async fn notify(&self, subject: &str, message: &str) -> Result<()> {
        let event = AlertEvent::custom("DSE-GENERIC", AlertSeverity::Warning, subject, message);
        self.send_alert(&event).await.map(|_| ())
    }
}

// ---------------------------------------------------------------------------
// 3. GuardedNotifier: severity filter + dedup window + per-channel rate limit + retry w/ backoff
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct DeliveryPolicy {
    pub min_severity: AlertSeverity,
    pub max_attempts: u32,
    pub initial_backoff: Duration,
    pub max_backoff: Duration,
    /// Suppress identical `dedup_key` alerts within this window (`Duration::ZERO` disables dedup).
    pub dedup_window: Duration,
    /// Per-channel sliding-window rate limit (`0` disables rate limiting).
    pub rate_limit_max: usize,
    pub rate_limit_window: Duration,
}

impl Default for DeliveryPolicy {
    fn default() -> Self {
        Self {
            min_severity: AlertSeverity::Info,
            max_attempts: 3,
            initial_backoff: Duration::from_millis(200),
            max_backoff: Duration::from_secs(5),
            dedup_window: Duration::from_secs(300),
            rate_limit_max: 30,
            rate_limit_window: Duration::from_secs(60),
        }
    }
}

struct GuardState {
    seen_dedup: HashMap<String, Instant>,
    in_flight_dedup: HashSet<String>,
    sent_timestamps: VecDeque<Instant>,
    in_flight_rate: usize,
}

struct GuardReservation<'a> {
    state: &'a StdMutex<GuardState>,
    dedup_key: Option<String>,
    rate_reserved: bool,
    committed: bool,
}

impl GuardReservation<'_> {
    fn commit(mut self, sent_at: Instant, record_dedup: bool, record_rate: bool) {
        self.committed = true;
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(key) = self.dedup_key.take() {
            st.in_flight_dedup.remove(&key);
            if record_dedup {
                st.seen_dedup.insert(key, sent_at);
            }
        }
        if self.rate_reserved {
            st.in_flight_rate = st.in_flight_rate.saturating_sub(1);
        }
        if record_rate {
            st.sent_timestamps.push_back(sent_at);
        }
    }
}

impl Drop for GuardReservation<'_> {
    fn drop(&mut self) {
        if self.committed {
            return;
        }
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(key) = self.dedup_key.take() {
            st.in_flight_dedup.remove(&key);
        }
        if self.rate_reserved {
            st.in_flight_rate = st.in_flight_rate.saturating_sub(1);
        }
    }
}

/// Wraps any [`RichNotifier`] with severity filtering, alert deduplication, per-channel sliding
/// window rate limiting, and exponential backoff retry.
pub struct GuardedNotifier {
    inner: Arc<dyn RichNotifier>,
    policy: DeliveryPolicy,
    state: StdMutex<GuardState>,
}

impl GuardedNotifier {
    pub fn new(inner: Arc<dyn RichNotifier>, policy: DeliveryPolicy) -> Self {
        Self {
            inner,
            policy,
            state: StdMutex::new(GuardState {
                seen_dedup: HashMap::new(),
                in_flight_dedup: HashSet::new(),
                sent_timestamps: VecDeque::new(),
                in_flight_rate: 0,
            }),
        }
    }
}

#[async_trait]
impl RichNotifier for GuardedNotifier {
    fn channel_name(&self) -> &str {
        self.inner.channel_name()
    }

    async fn send_alert(&self, event: &AlertEvent) -> Result<DeliveryOutcome> {
        if event.severity < self.policy.min_severity {
            return Ok(DeliveryOutcome::FilteredBySeverity);
        }

        let now = Instant::now();
        let reservation = {
            let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
            // Prune expired dedup keys
            if !self.policy.dedup_window.is_zero() {
                let win = self.policy.dedup_window;
                st.seen_dedup
                    .retain(|_, ts| now.saturating_duration_since(*ts) < win);
                if st.seen_dedup.contains_key(&event.dedup_key)
                    || st.in_flight_dedup.contains(&event.dedup_key)
                {
                    return Ok(DeliveryOutcome::Deduplicated);
                }
            }
            // Prune expired rate-limit timestamps
            let rate_enabled =
                self.policy.rate_limit_max > 0 && !self.policy.rate_limit_window.is_zero();
            if rate_enabled {
                let win = self.policy.rate_limit_window;
                while let Some(&front) = st.sent_timestamps.front() {
                    if now.saturating_duration_since(front) >= win {
                        st.sent_timestamps.pop_front();
                    } else {
                        break;
                    }
                }
                if st.sent_timestamps.len() + st.in_flight_rate >= self.policy.rate_limit_max {
                    return Ok(DeliveryOutcome::RateLimited);
                }
            }
            // Reserve in-flight dedup key and rate-limit slot before network I/O.
            let dedup_key = if !self.policy.dedup_window.is_zero() {
                st.in_flight_dedup.insert(event.dedup_key.clone());
                Some(event.dedup_key.clone())
            } else {
                None
            };
            if rate_enabled {
                st.in_flight_rate += 1;
            }
            GuardReservation {
                state: &self.state,
                dedup_key,
                rate_reserved: rate_enabled,
                committed: false,
            }
        };

        let max_attempts = self.policy.max_attempts.max(1);
        let mut backoff = self.policy.initial_backoff;
        let mut last_err = None;

        for attempt in 1..=max_attempts {
            match self.inner.send_alert(event).await {
                Ok(_) => {
                    reservation.commit(
                        Instant::now(),
                        !self.policy.dedup_window.is_zero(),
                        self.policy.rate_limit_max > 0,
                    );
                    return Ok(DeliveryOutcome::Sent { attempts: attempt });
                }
                Err(e) => {
                    last_err = Some(e);
                    if attempt < max_attempts {
                        if !backoff.is_zero() {
                            tokio::time::sleep(backoff).await;
                        }
                        backoff = backoff
                            .saturating_mul(2)
                            .min(self.policy.max_backoff.max(backoff));
                    }
                }
            }
        }

        Err(last_err.unwrap_or_else(|| Error::Backend("notification delivery failed".into())))
    }
}

#[async_trait]
impl Notifier for GuardedNotifier {
    async fn notify(&self, subject: &str, message: &str) -> Result<()> {
        let event = AlertEvent::custom("DSE-GENERIC", AlertSeverity::Warning, subject, message);
        self.send_alert(&event).await.map(|_| ())
    }
}

// ---------------------------------------------------------------------------
// 4. FanOutNotifier
// ---------------------------------------------------------------------------

/// Per-channel report returned by [`FanOutNotifier::fan_out`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChannelDeliveryReport {
    pub channel: String,
    pub ok: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub outcome: Option<DeliveryOutcome>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// Broadcasts every alert to all registered channels concurrently; a failure in one channel never
/// prevents delivery to the others.
#[derive(Clone, Default)]
pub struct FanOutNotifier {
    channels: Vec<Arc<dyn RichNotifier>>,
}

impl FanOutNotifier {
    pub fn new(channels: Vec<Arc<dyn RichNotifier>>) -> Self {
        Self { channels }
    }

    pub fn push(&mut self, channel: Arc<dyn RichNotifier>) {
        self.channels.push(channel);
    }

    pub fn is_empty(&self) -> bool {
        self.channels.is_empty()
    }

    pub async fn fan_out(&self, event: &AlertEvent) -> Vec<ChannelDeliveryReport> {
        let mut handles = Vec::with_capacity(self.channels.len());
        for ch in &self.channels {
            let ch = Arc::clone(ch);
            let ev = event.clone();
            handles.push(tokio::spawn(async move {
                let name = ch.channel_name().to_string();
                match ch.send_alert(&ev).await {
                    Ok(outcome) => ChannelDeliveryReport {
                        channel: name,
                        ok: true,
                        outcome: Some(outcome),
                        error: None,
                    },
                    Err(e) => ChannelDeliveryReport {
                        channel: name,
                        ok: false,
                        outcome: None,
                        error: Some(e.to_string()),
                    },
                }
            }));
        }

        let mut reports = Vec::with_capacity(handles.len());
        for h in handles {
            match h.await {
                Ok(r) => reports.push(r),
                Err(e) => reports.push(ChannelDeliveryReport {
                    channel: "unknown".into(),
                    ok: false,
                    outcome: None,
                    error: Some(format!("delivery task panicked: {e}")),
                }),
            }
        }
        reports
    }
}

#[async_trait]
impl RichNotifier for FanOutNotifier {
    fn channel_name(&self) -> &str {
        "fanout"
    }

    async fn send_alert(&self, event: &AlertEvent) -> Result<DeliveryOutcome> {
        let reports = self.fan_out(event).await;
        let errors: Vec<String> = reports
            .iter()
            .filter_map(|r| r.error.as_ref().map(|e| format!("{}: {e}", r.channel)))
            .collect();
        if !errors.is_empty() {
            return Err(Error::Backend(format!(
                "fan-out delivery failures: {}",
                errors.join("; ")
            )));
        }
        Ok(DeliveryOutcome::Sent { attempts: 1 })
    }
}

#[async_trait]
impl Notifier for FanOutNotifier {
    async fn notify(&self, subject: &str, message: &str) -> Result<()> {
        let event = AlertEvent::custom("DSE-GENERIC", AlertSeverity::Warning, subject, message);
        self.send_alert(&event).await.map(|_| ())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalogue::{AlertContext, AlertKind, AlertLang};
    use crate::secrets::EnvSecretProvider;
    use axum::Router;
    use axum::body::Bytes;
    use axum::extract::State;
    use axum::http::{HeaderMap, StatusCode};
    use axum::routing::post;
    use std::sync::atomic::{AtomicU32, Ordering};
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    use tokio::net::TcpListener;
    use tokio::sync::Mutex;

    #[derive(Clone)]
    struct RecordedWebhook {
        headers: BTreeMap<String, String>,
        body: Vec<u8>,
    }

    #[derive(Clone, Default)]
    struct MockWebhookState {
        fail_first_n: Arc<AtomicU32>,
        calls: Arc<AtomicU32>,
        recorded: Arc<Mutex<Vec<RecordedWebhook>>>,
    }

    async fn webhook_handler(
        State(st): State<MockWebhookState>,
        headers: HeaderMap,
        body: Bytes,
    ) -> StatusCode {
        let n = st.calls.fetch_add(1, Ordering::SeqCst);
        if n < st.fail_first_n.load(Ordering::SeqCst) {
            return StatusCode::SERVICE_UNAVAILABLE;
        }
        let mut hmap = BTreeMap::new();
        for (k, v) in &headers {
            if let Ok(s) = v.to_str() {
                hmap.insert(k.as_str().to_ascii_lowercase(), s.to_string());
            }
        }
        st.recorded.lock().await.push(RecordedWebhook {
            headers: hmap,
            body: body.to_vec(),
        });
        StatusCode::OK
    }

    async fn start_mock_webhook(fail_first_n: u32) -> (String, MockWebhookState) {
        let st = MockWebhookState {
            fail_first_n: Arc::new(AtomicU32::new(fail_first_n)),
            calls: Arc::new(AtomicU32::new(0)),
            recorded: Arc::new(Mutex::new(Vec::new())),
        };
        let app = Router::new()
            .route("/hook", post(webhook_handler))
            .with_state(st.clone());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        (format!("http://{addr}/hook"), st)
    }

    #[tokio::test]
    async fn webhook_posts_json_with_valid_hmac_signature_and_retries() {
        let (url, st) = start_mock_webhook(2).await;
        let secrets = Arc::new(EnvSecretProvider::with_lookup(|k| {
            (k == "HOOK_SECRET").then(|| "top-secret-hmac-key".into())
        }));
        let inner = Arc::new(
            WebhookNotifier::new(
                WebhookConfig {
                    name: "ops-hook".into(),
                    url,
                    secret_ref: Some("env:HOOK_SECRET".into()),
                    timeout_ms: 5_000,
                    extra_headers: BTreeMap::new(),
                },
                secrets,
            )
            .unwrap(),
        );
        let guarded = GuardedNotifier::new(
            inner,
            DeliveryPolicy {
                min_severity: AlertSeverity::Info,
                max_attempts: 4,
                initial_backoff: Duration::from_millis(5),
                max_backoff: Duration::from_millis(20),
                dedup_window: Duration::from_secs(60),
                rate_limit_max: 10,
                rate_limit_window: Duration::from_secs(60),
            },
        );

        let ev = AlertKind::DqDiff.render(
            AlertLang::En,
            &AlertContext {
                table: Some("lot_hist".into()),
                source: Some("ora_mfga".into()),
                detail: Some("diff=2 rows".into()),
                ..Default::default()
            },
        );

        // First call succeeds on attempt 3 after 2 transient 503 responses
        let out1 = guarded.send_alert(&ev).await.unwrap();
        assert_eq!(out1, DeliveryOutcome::Sent { attempts: 3 });

        // Identical alert within dedup window is suppressed
        let out2 = guarded.send_alert(&ev).await.unwrap();
        assert_eq!(out2, DeliveryOutcome::Deduplicated);

        let rec = st.recorded.lock().await;
        assert_eq!(rec.len(), 1);
        let ts: i64 = rec[0].headers[WEBHOOK_TS_HEADER].parse().unwrap();
        let sig = &rec[0].headers[WEBHOOK_SIG_HEADER];
        assert!(verify_webhook_signature(
            "top-secret-hmac-key",
            ts,
            &rec[0].body,
            sig
        ));
        assert!(!verify_webhook_signature(
            "wrong-secret",
            ts,
            &rec[0].body,
            sig
        ));
        assert_eq!(rec[0].headers[WEBHOOK_CODE_HEADER], "DSE-001");
        assert_eq!(rec[0].headers[WEBHOOK_SEVERITY_HEADER], "critical");
    }

    #[tokio::test]
    async fn per_channel_rate_limit_and_severity_filter_and_fanout() {
        let (url_a, st_a) = start_mock_webhook(0).await;
        let (url_b, st_b) = start_mock_webhook(100).await; // always fails
        let secrets = Arc::new(EnvSecretProvider::new());

        let ch_a = Arc::new(GuardedNotifier::new(
            Arc::new(
                WebhookNotifier::new(
                    WebhookConfig {
                        name: "chan-a".into(),
                        url: url_a,
                        secret_ref: None,
                        timeout_ms: 5_000,
                        extra_headers: BTreeMap::new(),
                    },
                    Arc::clone(&secrets) as _,
                )
                .unwrap(),
            ),
            DeliveryPolicy {
                min_severity: AlertSeverity::Warning,
                max_attempts: 1,
                initial_backoff: Duration::ZERO,
                max_backoff: Duration::ZERO,
                dedup_window: Duration::ZERO,
                rate_limit_max: 2,
                rate_limit_window: Duration::from_secs(60),
            },
        ));
        let ch_b = Arc::new(GuardedNotifier::new(
            Arc::new(
                WebhookNotifier::new(
                    WebhookConfig {
                        name: "chan-b".into(),
                        url: url_b,
                        secret_ref: None,
                        timeout_ms: 5_000,
                        extra_headers: BTreeMap::new(),
                    },
                    secrets,
                )
                .unwrap(),
            ),
            DeliveryPolicy {
                min_severity: AlertSeverity::Info,
                max_attempts: 1,
                initial_backoff: Duration::ZERO,
                max_backoff: Duration::ZERO,
                dedup_window: Duration::ZERO,
                rate_limit_max: 10,
                rate_limit_window: Duration::from_secs(60),
            },
        ));

        // Info event filtered out on chan-a (min_severity=Warning)
        let info_ev = AlertEvent::custom("DSE-009", AlertSeverity::Info, "purge", "ok");
        assert_eq!(
            ch_a.send_alert(&info_ev).await.unwrap(),
            DeliveryOutcome::FilteredBySeverity
        );

        // Two Warning events pass, third is rate-limited
        let w1 = AlertEvent::custom("DSE-003", AlertSeverity::Warning, "lag1", "high");
        let w2 = AlertEvent::custom("DSE-003", AlertSeverity::Warning, "lag2", "high");
        let w3 = AlertEvent::custom("DSE-003", AlertSeverity::Warning, "lag3", "high");
        assert_eq!(
            ch_a.send_alert(&w1).await.unwrap(),
            DeliveryOutcome::Sent { attempts: 1 }
        );
        // FanOut delivers to chan-a even though chan-b fails
        let fanout = FanOutNotifier::new(vec![Arc::clone(&ch_a) as _, ch_b]);
        let reports = fanout.fan_out(&w2).await;
        assert_eq!(reports.len(), 2);
        assert!(reports.iter().any(|r| r.channel == "chan-a" && r.ok));
        assert!(reports.iter().any(|r| r.channel == "chan-b" && !r.ok));
        assert_eq!(st_a.recorded.lock().await.len(), 2);
        assert_eq!(st_b.calls.load(Ordering::SeqCst), 1);

        // Third event on chan-a hits rate limit
        assert_eq!(
            ch_a.send_alert(&w3).await.unwrap(),
            DeliveryOutcome::RateLimited
        );
    }

    #[derive(Debug, Default)]
    struct CapturedSmtpMail {
        auth_lines: Vec<String>,
        mail_from: Option<String>,
        rcpt_to: Vec<String>,
        data: String,
    }

    async fn start_fake_smtp_server() -> (u16, Arc<Mutex<Vec<CapturedSmtpMail>>>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let captured = Arc::new(Mutex::new(Vec::new()));
        let cap_clone = Arc::clone(&captured);

        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let cap = Arc::clone(&cap_clone);
                tokio::spawn(async move {
                    let (read_half, mut write_half) = stream.into_split();
                    let mut reader = BufReader::new(read_half);
                    let _ = write_half.write_all(b"220 fake-dse-smtp ESMTP\r\n").await;

                    let mut mail = CapturedSmtpMail::default();
                    let mut in_data = false;
                    let mut line = String::new();
                    loop {
                        line.clear();
                        let Ok(n) = reader.read_line(&mut line).await else {
                            break;
                        };
                        if n == 0 {
                            break;
                        }
                        if in_data {
                            if line == ".\r\n" || line == ".\n" {
                                in_data = false;
                                cap.lock().await.push(mail);
                                mail = CapturedSmtpMail::default();
                                let _ = write_half.write_all(b"250 OK queued\r\n").await;
                            } else {
                                mail.data.push_str(&line);
                            }
                            continue;
                        }

                        let trimmed = line.trim();
                        let upper = trimmed.to_ascii_uppercase();
                        if upper.starts_with("EHLO") || upper.starts_with("HELO") {
                            let _ = write_half
                                .write_all(b"250-fake-dse-smtp\r\n250 AUTH PLAIN LOGIN\r\n")
                                .await;
                        } else if upper.starts_with("AUTH") {
                            mail.auth_lines.push(trimmed.to_string());
                            let _ = write_half
                                .write_all(b"235 Authentication successful\r\n")
                                .await;
                        } else if upper.starts_with("MAIL FROM:") {
                            mail.mail_from = Some(trimmed.to_string());
                            let _ = write_half.write_all(b"250 OK\r\n").await;
                        } else if upper.starts_with("RCPT TO:") {
                            mail.rcpt_to.push(trimmed.to_string());
                            let _ = write_half.write_all(b"250 OK\r\n").await;
                        } else if upper == "DATA" {
                            in_data = true;
                            let _ = write_half
                                .write_all(b"354 End data with <CR><LF>.<CR><LF>\r\n")
                                .await;
                        } else if upper == "QUIT" {
                            let _ = write_half.write_all(b"221 Bye\r\n").await;
                            break;
                        } else {
                            let _ = write_half.write_all(b"250 OK\r\n").await;
                        }
                    }
                });
            }
        });

        (port, captured)
    }

    #[tokio::test]
    async fn smtp_notifier_delivers_to_in_process_fake_smtp_and_enforces_starttls() {
        let (port, captured) = start_fake_smtp_server().await;
        let secrets = Arc::new(EnvSecretProvider::with_lookup(|k| {
            (k == "SMTP_PASS").then(|| "smtp-secret-42".into())
        }));

        // 1. Default StartTls mode MUST fail against a server not advertising STARTTLS
        let starttls_notifier = SmtpNotifier::new(
            SmtpConfig {
                name: "ops-mail-tls".into(),
                host: "127.0.0.1".into(),
                port,
                username: Some("dse-bot".into()),
                password_secret_ref: Some("env:SMTP_PASS".into()),
                from: "dse@intranet.local".into(),
                to: vec!["dba@intranet.local".into()],
                tls: SmtpTlsMode::StartTls,
                timeout_ms: 5_000,
            },
            Arc::clone(&secrets) as _,
        )
        .unwrap();
        let ev = AlertKind::ApprovalPending.render(
            AlertLang::En,
            &AlertContext {
                table: Some("lot_hist".into()),
                actor: Some("oper1".into()),
                action: Some("DataInit".into()),
                approval_id: Some(9),
                detail: Some("initial load".into()),
                ..Default::default()
            },
        );
        let tls_err = starttls_notifier
            .send_alert(&ev)
            .await
            .unwrap_err()
            .to_string();
        assert!(!tls_err.contains("smtp-secret-42"));

        // 2. Plain localhost mode succeeds against our in-process fake SMTP server
        let plain_notifier = SmtpNotifier::new(
            SmtpConfig {
                name: "ops-mail-local".into(),
                host: "127.0.0.1".into(),
                port,
                username: Some("dse-bot".into()),
                password_secret_ref: Some("env:SMTP_PASS".into()),
                from: "dse@intranet.local".into(),
                to: vec!["dba@intranet.local".into()],
                tls: SmtpTlsMode::None,
                timeout_ms: 5_000,
            },
            secrets,
        )
        .unwrap();
        assert!(!format!("{plain_notifier:?}").contains("smtp-secret-42"));

        plain_notifier.send_alert(&ev).await.unwrap();
        let mails = captured.lock().await;
        assert_eq!(mails.len(), 1);
        assert!(!mails[0].auth_lines.is_empty(), "SMTP AUTH must be used");
        assert!(
            mails[0]
                .mail_from
                .as_deref()
                .unwrap_or("")
                .contains("dse@intranet.local")
        );
        assert!(mails[0].rcpt_to[0].contains("dba@intranet.local"));
        assert!(mails[0].data.contains("X-Dse-Alert-Code: DSE-010"));
        assert!(mails[0].data.contains("X-Dse-Severity: warning"));
        assert!(mails[0].data.contains("lot_hist"));
    }

    #[test]
    fn teams_payload_format_builds_adaptive_card_and_preserves_hmac() {
        let ev = AlertKind::DqDiff.render(
            AlertLang::En,
            &AlertContext {
                table: Some("lot_hist".into()),
                source: Some("ora_mfga".into()),
                detail: Some("diff=2 rows".into()),
                ..Default::default()
            },
        );
        let notifier = WebhookNotifier::new(
            WebhookConfig {
                name: "ops-teams".into(),
                url: "https://teams.example.local/webhookb2/secret-token".into(),
                secret_ref: Some("env:TEAMS_HMAC".into()),
                timeout_ms: 5_000,
                extra_headers: BTreeMap::new(),
            },
            Arc::new(EnvSecretProvider::new()),
        )
        .unwrap()
        .with_payload_format(WebhookPayloadFormat::Teams);

        assert_eq!(notifier.payload_format(), WebhookPayloadFormat::Teams);
        let body = notifier.encode_payload(&ev).unwrap();
        let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(json["type"], "message");
        let att = &json["attachments"][0];
        assert_eq!(
            att["contentType"],
            "application/vnd.microsoft.card.adaptive"
        );
        assert_eq!(att["content"]["type"], "AdaptiveCard");
        assert_eq!(att["content"]["version"], "1.4");
        let card_body = att["content"]["body"].as_array().unwrap();
        assert_eq!(card_body[0]["color"], "Attention");
        assert!(
            card_body[0]["text"]
                .as_str()
                .unwrap()
                .contains("[CRITICAL]")
        );
        assert!(card_body[0]["text"].as_str().unwrap().contains("DSE-001"));
        let facts = card_body[1]["facts"].as_array().unwrap();
        assert!(
            facts
                .iter()
                .any(|f| f["title"] == "Code" && f["value"] == "DSE-001")
        );
        assert!(
            facts
                .iter()
                .any(|f| f["title"] == "Table" && f["value"] == "lot_hist")
        );
        assert_eq!(card_body[2]["text"], ev.message);

        // HMAC signature works identically over the Teams JSON body.
        let sig = compute_webhook_signature("teams-secret", 1_700_000_000, &body).unwrap();
        assert!(verify_webhook_signature(
            "teams-secret",
            1_700_000_000,
            &body,
            &sig
        ));
    }

    #[tokio::test]
    async fn webhook_client_does_not_follow_redirects() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let target_hits = Arc::new(AtomicUsize::new(0));
        let target_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let target_addr = target_listener.local_addr().unwrap();
        let hits_clone = Arc::clone(&target_hits);
        tokio::spawn(async move {
            while let Ok((mut sock, _)) = target_listener.accept().await {
                hits_clone.fetch_add(1, Ordering::SeqCst);
                let mut buf = [0u8; 512];
                let _ = sock.read(&mut buf).await;
                let _ = sock
                    .write_all(
                        b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok",
                    )
                    .await;
            }
        });

        let redirect_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let redirect_addr = redirect_listener.local_addr().unwrap();
        tokio::spawn(async move {
            if let Ok((mut sock, _)) = redirect_listener.accept().await {
                let mut buf = [0u8; 1024];
                let _ = sock.read(&mut buf).await;
                let resp = format!(
                    "HTTP/1.1 307 Temporary Redirect\r\nLocation: http://{target_addr}/internal\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                );
                let _ = sock.write_all(resp.as_bytes()).await;
            }
        });

        let notifier = WebhookNotifier::new(
            WebhookConfig {
                name: "redirect-test".into(),
                url: format!("http://{redirect_addr}/hook"),
                secret_ref: None,
                timeout_ms: 2_000,
                extra_headers: BTreeMap::new(),
            },
            Arc::new(EnvSecretProvider::new()),
        )
        .unwrap();

        let event = AlertEvent::custom("DSE-TEST", AlertSeverity::Info, "test", "body");
        let err = notifier
            .send_alert(&event)
            .await
            .expect_err("redirect response must not be treated as success");
        assert!(
            err.to_string().contains("307"),
            "expected HTTP 307 error, got: {err}"
        );
        assert_eq!(
            target_hits.load(Ordering::SeqCst),
            0,
            "webhook client must never follow redirects to internal endpoints"
        );
    }

    #[tokio::test]
    async fn guarded_notifier_reserves_in_flight_dedup_and_rate_limit() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::sync::Notify;

        struct GateNotifier {
            calls: AtomicUsize,
            started: Notify,
            release: Notify,
        }

        #[async_trait]
        impl RichNotifier for GateNotifier {
            fn channel_name(&self) -> &str {
                "gate"
            }
            async fn send_alert(&self, _event: &AlertEvent) -> Result<DeliveryOutcome> {
                self.calls.fetch_add(1, Ordering::SeqCst);
                self.started.notify_one();
                self.release.notified().await;
                Ok(DeliveryOutcome::Sent { attempts: 1 })
            }
        }

        // 1. Concurrent identical alerts: second is deduplicated while first is in flight.
        let gate = Arc::new(GateNotifier {
            calls: AtomicUsize::new(0),
            started: Notify::new(),
            release: Notify::new(),
        });
        let guarded = Arc::new(GuardedNotifier::new(
            Arc::clone(&gate) as _,
            DeliveryPolicy {
                min_severity: AlertSeverity::Info,
                max_attempts: 1,
                initial_backoff: Duration::ZERO,
                max_backoff: Duration::ZERO,
                dedup_window: Duration::from_secs(60),
                rate_limit_max: 10,
                rate_limit_window: Duration::from_secs(60),
            },
        ));
        let ev = AlertEvent::custom("DSE-001", AlertSeverity::Critical, "dq", "diff");
        let g1 = Arc::clone(&guarded);
        let ev1 = ev.clone();
        let h1 = tokio::spawn(async move { g1.send_alert(&ev1).await });
        gate.started.notified().await;

        let out2 = guarded.send_alert(&ev).await.unwrap();
        assert_eq!(out2, DeliveryOutcome::Deduplicated);
        gate.release.notify_one();
        assert_eq!(
            h1.await.unwrap().unwrap(),
            DeliveryOutcome::Sent { attempts: 1 }
        );
        assert_eq!(gate.calls.load(Ordering::SeqCst), 1);

        // 2. Concurrent distinct alerts hitting rate_limit_max = 1: second is rate-limited in flight.
        let gate2 = Arc::new(GateNotifier {
            calls: AtomicUsize::new(0),
            started: Notify::new(),
            release: Notify::new(),
        });
        let guarded2 = Arc::new(GuardedNotifier::new(
            Arc::clone(&gate2) as _,
            DeliveryPolicy {
                min_severity: AlertSeverity::Info,
                max_attempts: 1,
                initial_backoff: Duration::ZERO,
                max_backoff: Duration::ZERO,
                dedup_window: Duration::ZERO,
                rate_limit_max: 1,
                rate_limit_window: Duration::from_secs(60),
            },
        ));
        let g2 = Arc::clone(&guarded2);
        let ev_a = AlertEvent::custom("DSE-003", AlertSeverity::Warning, "lag-a", "a");
        let ev_b = AlertEvent::custom("DSE-003", AlertSeverity::Warning, "lag-b", "b");
        let h2 = tokio::spawn(async move { g2.send_alert(&ev_a).await });
        gate2.started.notified().await;

        let out_b = guarded2.send_alert(&ev_b).await.unwrap();
        assert_eq!(out_b, DeliveryOutcome::RateLimited);
        gate2.release.notify_one();
        assert_eq!(
            h2.await.unwrap().unwrap(),
            DeliveryOutcome::Sent { attempts: 1 }
        );
        assert_eq!(gate2.calls.load(Ordering::SeqCst), 1);
    }
}

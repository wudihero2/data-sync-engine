//! Notification dispatcher wiring `dse-ops` (`WebhookNotifier`, `SmtpNotifier`,
//! `GuardedNotifier`, `FanOutNotifier`, `AlertEvent`) to `dse-server`'s `ConfigRepo` and
//! `SecretProvider`.

use crate::models::{ConfigRepo, NotificationChannelConfig};
use dse_core::traits::SecretProvider;
use dse_core::{Error, Result};
use dse_ops::{
    AlertEvent, AlertLang, AlertSeverity, ChannelDeliveryReport, DeliveryPolicy, FanOutNotifier,
    GuardedNotifier, RichNotifier, SmtpConfig, SmtpNotifier, SmtpTlsMode, WebhookConfig,
    WebhookNotifier, WebhookPayloadFormat,
};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

/// Dispatches alerts across all enabled [`NotificationChannelConfig`] channels stored in
/// [`ConfigRepo`], resolving secret references at send time via [`SecretProvider`].
#[derive(Clone)]
pub struct NotificationDispatcher {
    config_repo: ConfigRepo,
    secrets: Arc<dyn SecretProvider>,
}

impl NotificationDispatcher {
    pub fn new(config_repo: ConfigRepo, secrets: Arc<dyn SecretProvider>) -> Self {
        Self {
            config_repo,
            secrets,
        }
    }

    pub fn with_secrets(&self, secrets: Arc<dyn SecretProvider>) -> Self {
        Self {
            config_repo: self.config_repo.clone(),
            secrets,
        }
    }

    fn build_channel_notifier(
        &self,
        cfg: &NotificationChannelConfig,
        bypass_guards: bool,
    ) -> Result<Arc<dyn RichNotifier>> {
        let inner: Arc<dyn RichNotifier> = match cfg.kind.as_str() {
            "webhook" | "teams" => {
                let url = cfg
                    .webhook_url
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| Error::InvalidInput("missing webhook_url".into()))?;
                let format = if cfg.kind == "teams" {
                    WebhookPayloadFormat::Teams
                } else {
                    WebhookPayloadFormat::Generic
                };
                Arc::new(
                    WebhookNotifier::new(
                        WebhookConfig {
                            name: cfg.name.clone(),
                            url: url.to_string(),
                            secret_ref: cfg
                                .webhook_secret_ref
                                .as_deref()
                                .map(str::trim)
                                .filter(|s| !s.is_empty())
                                .map(str::to_string),
                            timeout_ms: 10_000,
                            extra_headers: BTreeMap::new(),
                        },
                        Arc::clone(&self.secrets),
                    )?
                    .with_payload_format(format),
                )
            }
            "smtp" => {
                let host = cfg
                    .smtp_host
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| Error::InvalidInput("missing smtp_host".into()))?;
                let from = cfg
                    .smtp_from
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| Error::InvalidInput("missing smtp_from".into()))?;
                let tls = SmtpTlsMode::parse(&cfg.smtp_tls)?;
                Arc::new(SmtpNotifier::new(
                    SmtpConfig {
                        name: cfg.name.clone(),
                        host: host.to_string(),
                        port: cfg.smtp_port.unwrap_or(587),
                        username: cfg
                            .smtp_username
                            .as_deref()
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                            .map(str::to_string),
                        password_secret_ref: cfg
                            .smtp_password_secret_ref
                            .as_deref()
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                            .map(str::to_string),
                        from: from.to_string(),
                        to: cfg.smtp_to.clone(),
                        tls,
                        timeout_ms: 15_000,
                    },
                    Arc::clone(&self.secrets),
                )?)
            }
            other => {
                return Err(Error::InvalidInput(format!(
                    "unsupported notification channel kind '{other}'"
                )));
            }
        };

        if bypass_guards {
            return Ok(inner);
        }

        let min_severity = AlertSeverity::parse(&cfg.min_severity).unwrap_or(AlertSeverity::Info);
        let policy = DeliveryPolicy {
            min_severity,
            max_attempts: 3,
            initial_backoff: Duration::from_millis(100),
            max_backoff: Duration::from_secs(2),
            dedup_window: Duration::from_secs(cfg.dedup_window_secs),
            rate_limit_max: cfg.rate_limit_per_min as usize,
            rate_limit_window: Duration::from_secs(60),
        };
        Ok(Arc::new(GuardedNotifier::new(inner, policy)))
    }

    /// Broadcast an [`AlertEvent`] across all enabled notification channels.
    pub async fn dispatch_alert(&self, event: &AlertEvent) -> Vec<ChannelDeliveryReport> {
        let Ok(rows) = self.config_repo.list_notification_channels().await else {
            return Vec::new();
        };
        let mut fanout = FanOutNotifier::default();
        let mut build_errors = Vec::new();
        for row in rows {
            if !row.item.enabled {
                continue;
            }
            match self.build_channel_notifier(&row.item, false) {
                Ok(ch) => fanout.push(ch),
                Err(e) => build_errors.push(ChannelDeliveryReport {
                    channel: row.item.name,
                    ok: false,
                    outcome: None,
                    error: Some(e.to_string()),
                }),
            }
        }
        let mut reports = fanout.fan_out(event).await;
        reports.extend(build_errors);
        reports
    }

    /// Send an approval-free diagnostic test alert to a single named notification channel.
    pub async fn send_test_alert(
        &self,
        channel_name: &str,
        actor: &str,
        lang: AlertLang,
    ) -> Result<ChannelDeliveryReport> {
        let Some(entry) = self
            .config_repo
            .get_notification_channel(channel_name)
            .await?
        else {
            return Err(Error::NotFound);
        };
        let notifier = self.build_channel_notifier(&entry.item, true)?;
        let event = AlertEvent::test_alert(lang, actor, &entry.item.name);
        match notifier.send_alert(&event).await {
            Ok(outcome) => Ok(ChannelDeliveryReport {
                channel: entry.item.name,
                ok: true,
                outcome: Some(outcome),
                error: None,
            }),
            Err(e) => Ok(ChannelDeliveryReport {
                channel: entry.item.name,
                ok: false,
                outcome: None,
                error: Some(e.to_string()),
            }),
        }
    }
}

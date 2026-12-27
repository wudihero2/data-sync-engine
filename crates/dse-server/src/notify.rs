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
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

struct CachedChannel {
    version: u64,
    config: NotificationChannelConfig,
    notifier: Arc<dyn RichNotifier>,
}

/// Dispatches alerts across all enabled [`NotificationChannelConfig`] channels stored in
/// [`ConfigRepo`], resolving secret references at send time via [`SecretProvider`].
///
/// Reuses [`GuardedNotifier`] instances per `(channel_name, config_version, config)` so dedup
/// windows and per-minute rate limits persist across repeated dispatches while evicting removed
/// or modified channels.
#[derive(Clone)]
pub struct NotificationDispatcher {
    config_repo: ConfigRepo,
    secrets: Arc<dyn SecretProvider>,
    guards: Arc<Mutex<HashMap<String, CachedChannel>>>,
}

impl NotificationDispatcher {
    pub fn new(config_repo: ConfigRepo, secrets: Arc<dyn SecretProvider>) -> Self {
        Self {
            config_repo,
            secrets,
            guards: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    pub fn with_secrets(&self, secrets: Arc<dyn SecretProvider>) -> Self {
        Self {
            config_repo: self.config_repo.clone(),
            secrets,
            guards: Arc::new(Mutex::new(HashMap::new())),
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

    fn get_or_build_guarded(
        &self,
        version: u64,
        cfg: &NotificationChannelConfig,
    ) -> Result<Arc<dyn RichNotifier>> {
        {
            let guards = self.guards.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(cached) = guards.get(&cfg.name)
                && cached.version == version
                && cached.config == *cfg
            {
                return Ok(Arc::clone(&cached.notifier));
            }
        }

        match self.build_channel_notifier(cfg, false) {
            Ok(built) => {
                let mut guards = self.guards.lock().unwrap_or_else(|e| e.into_inner());
                if let Some(cached) = guards.get(&cfg.name)
                    && cached.version == version
                    && cached.config == *cfg
                {
                    return Ok(Arc::clone(&cached.notifier));
                }
                guards.insert(
                    cfg.name.clone(),
                    CachedChannel {
                        version,
                        config: cfg.clone(),
                        notifier: Arc::clone(&built),
                    },
                );
                Ok(built)
            }
            Err(e) => {
                let mut guards = self.guards.lock().unwrap_or_else(|e| e.into_inner());
                guards.remove(&cfg.name);
                Err(e)
            }
        }
    }

    /// Broadcast an [`AlertEvent`] across all enabled notification channels.
    pub async fn dispatch_alert(&self, event: &AlertEvent) -> Vec<ChannelDeliveryReport> {
        let rows = match self.config_repo.list_notification_channels().await {
            Ok(rows) => rows,
            Err(e) => {
                tracing::warn!(
                    error = %e,
                    "failed to load notification channels for alert dispatch"
                );
                return Vec::new();
            }
        };

        let active_names: HashSet<&str> = rows
            .iter()
            .filter(|row| row.item.enabled)
            .map(|row| row.item.name.as_str())
            .collect();
        {
            let mut guards = self.guards.lock().unwrap_or_else(|e| e.into_inner());
            guards.retain(|name, _| active_names.contains(name.as_str()));
        }

        let mut fanout = FanOutNotifier::default();
        let mut build_errors = Vec::new();
        for row in rows {
            if !row.item.enabled {
                continue;
            }
            match self.get_or_build_guarded(row.version, &row.item) {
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

#[cfg(test)]
mod tests {
    use super::*;
    use dse_coord_local::Local;
    use dse_ops::{DeliveryOutcome, EnvSecretProvider};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    async fn start_counting_webhook() -> (String, Arc<AtomicUsize>) {
        let hits = Arc::new(AtomicUsize::new(0));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let hits_clone = Arc::clone(&hits);
        tokio::spawn(async move {
            while let Ok((mut sock, _)) = listener.accept().await {
                hits_clone.fetch_add(1, Ordering::SeqCst);
                let mut buf = [0u8; 4096];
                let _ = sock.read(&mut buf).await;
                let _ = sock
                    .write_all(
                        b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok",
                    )
                    .await;
            }
        });
        (format!("http://{addr}/hook"), hits)
    }

    fn webhook_channel(
        name: &str,
        url: String,
        dedup_window_secs: u64,
        rate_limit_per_min: u32,
    ) -> NotificationChannelConfig {
        NotificationChannelConfig {
            name: name.to_string(),
            kind: "webhook".to_string(),
            enabled: true,
            min_severity: "info".to_string(),
            webhook_url: Some(url),
            webhook_secret_ref: None,
            smtp_host: None,
            smtp_port: None,
            smtp_username: None,
            smtp_password_secret_ref: None,
            smtp_from: None,
            smtp_to: Vec::new(),
            smtp_tls: "starttls".to_string(),
            rate_limit_per_min,
            dedup_window_secs,
        }
    }

    #[tokio::test]
    async fn dispatch_alert_deduplicates_across_dispatches_and_evicts_on_change() {
        let (url, hits) = start_counting_webhook().await;
        let repo = ConfigRepo::new(Arc::new(Local::default()));
        let saved = repo
            .put_notification_channel(webhook_channel("ops-hook", url.clone(), 60, 10), None)
            .await
            .unwrap();

        let dispatcher =
            NotificationDispatcher::new(repo.clone(), Arc::new(EnvSecretProvider::new()));
        let event = AlertEvent::custom("DSE-001", AlertSeverity::Critical, "dq diff", "2 rows");

        let r1 = dispatcher.dispatch_alert(&event).await;
        assert_eq!(r1.len(), 1);
        assert!(r1[0].ok);
        assert_eq!(r1[0].outcome, Some(DeliveryOutcome::Sent { attempts: 1 }));

        // Second dispatch of the same alert within dedup window is deduplicated.
        let r2 = dispatcher.dispatch_alert(&event).await;
        assert_eq!(r2.len(), 1);
        assert!(r2[0].ok);
        assert_eq!(r2[0].outcome, Some(DeliveryOutcome::Deduplicated));
        assert_eq!(hits.load(Ordering::SeqCst), 1);

        // Updating the channel config invalidates the cached guard so delivery resumes.
        let mut updated = saved.item.clone();
        updated.dedup_window_secs = 120;
        let saved2 = repo
            .put_notification_channel(updated, Some(saved.version))
            .await
            .unwrap();
        let r3 = dispatcher.dispatch_alert(&event).await;
        assert_eq!(r3.len(), 1);
        assert_eq!(r3[0].outcome, Some(DeliveryOutcome::Sent { attempts: 1 }));
        assert_eq!(hits.load(Ordering::SeqCst), 2);

        // Disabling the channel evicts its guard from the cache.
        let mut disabled = saved2.item.clone();
        disabled.enabled = false;
        repo.put_notification_channel(disabled, Some(saved2.version))
            .await
            .unwrap();
        let r4 = dispatcher.dispatch_alert(&event).await;
        assert!(r4.is_empty());
        assert!(dispatcher.guards.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn dispatch_alert_enforces_rate_limit_across_dispatches() {
        let (url, hits) = start_counting_webhook().await;
        let repo = ConfigRepo::new(Arc::new(Local::default()));
        repo.put_notification_channel(webhook_channel("rate-hook", url, 0, 2), None)
            .await
            .unwrap();

        let dispatcher = NotificationDispatcher::new(repo, Arc::new(EnvSecretProvider::new()));

        let e1 = AlertEvent::custom("DSE-003", AlertSeverity::Warning, "lag-1", "high");
        let e2 = AlertEvent::custom("DSE-003", AlertSeverity::Warning, "lag-2", "high");
        let e3 = AlertEvent::custom("DSE-003", AlertSeverity::Warning, "lag-3", "high");

        let r1 = dispatcher.dispatch_alert(&e1).await;
        let r2 = dispatcher.dispatch_alert(&e2).await;
        let r3 = dispatcher.dispatch_alert(&e3).await;

        assert_eq!(r1[0].outcome, Some(DeliveryOutcome::Sent { attempts: 1 }));
        assert_eq!(r2[0].outcome, Some(DeliveryOutcome::Sent { attempts: 1 }));
        assert_eq!(r3[0].outcome, Some(DeliveryOutcome::RateLimited));
        assert_eq!(hits.load(Ordering::SeqCst), 2);
    }
}

//! `dse-server` — Web console and HTTP API skeleton for `doris-sync-engine`.
//!
//! Provides:
//! - Axum + Askama bilingual (`zh-TW` / `en`) console with embedded Bootstrap 5.3 assets
//! - Argon2id password authentication, HMAC-signed `HttpOnly; SameSite=Lax` cookies,
//!   CSRF verification on every `POST`, login lockout rate limiting, and explicit first-admin bootstrap
//! - 4-role RBAC (`viewer`, `operator`, `approver`, `admin`) enforced on every route
//! - Append-only [`AuditStore`] trait + [`InMemoryAuditStore`]
//! - Two-person approval workflow (`DataInit`, `SwitchSource`, `Replay`, `Purge`) plus
//!   admin-only emergency single-person execution flagged in audit
//! - `/healthz` and Prometheus `/metrics`

pub mod approval;
pub mod audit;
pub mod auth;
pub mod i18n;
pub mod metrics;
pub mod models;
pub mod web;

pub use approval::{ApprovalRequest, ApprovalService, ApprovalStatus, DangerousAction};
pub use audit::{AuditEntry, AuditStore, InMemoryAuditStore};
pub use auth::{
    CSRF_COOKIE_NAME, LANG_COOKIE_NAME, LoginRateLimiter, PublicUser, Role, SESSION_COOKIE_NAME,
    Session, SessionManager, UserService, generate_signing_key, hash_password, verify_password,
};
pub use i18n::{Lang, Strings};
pub use metrics::Metrics;
pub use models::{ConfigRepo, ScheduleConfig, SourceConfig, SyncTableConfig, Versioned};
pub use web::{AppState, build_router};

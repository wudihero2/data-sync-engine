//! Automated UI / page-rule tests (design section 14, patterned after `cdc-console/tests/ui_rules.rs`).
//!
//! Verifies BOTH raw templates/JS AND every rendered HTTP page in both `zh-TW` and `en`:
//! 1. Minimal text (no `alert-info`, `cc-lead`, `<footer>`, or explanation `<p>` outside the tour).
//! 2. Every action is a visible button (`.btn`); no plain clickable text links (except sidebar,
//!    breadcrumbs, and language switcher); no hidden `⋯` / `dropdown-item` menus.
//! 3. Any non-navigation `<button type="button">` opens a Bootstrap modal dialog (`data-bs-toggle="modal"`)
//!    whose `data-bs-target="#..."` exists on the same page.
//! 4. No `confirm()`, `alert()`, `prompt()`, inline `<script>`, `onclick=`, or `onsubmit=`.
//! 5. Help text lives ONLY in the guided tour (`data-tour` + `data-tour-text`), and every console
//!    page has a guided tour.
//! 6. Zero CDN / external asset URLs (100% intranet-safe).

mod common;

use axum::http::StatusCode;
use common::{TestEnv, body_text, form_encode};
use dse_core::meta_columns::{MetaColumn, MetaColumnNames, MetaColumnNamesRevision};
use dse_core::traits::{Checkpoint, WorkerInfo};
use dse_core::{PartitionGranularity, RawPartition, Split, SplitPayload, TableLayout};
use dse_server::{
    DangerousAction, NotificationChannelConfig, Role, ScheduleConfig, SourceConfig,
    SyncTableConfig, TableBootstrapStatus,
};
use serde_json::json;
use std::fs;
use std::path::Path;
use std::time::Duration;

fn read_templates() -> Vec<(String, String)> {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("templates");
    let mut out = Vec::new();
    for entry in fs::read_dir(&dir).unwrap() {
        let path = entry.unwrap().path();
        if path.extension().and_then(|s| s.to_str()) == Some("html") {
            let name = path.file_name().unwrap().to_string_lossy().into_owned();
            out.push((name, fs::read_to_string(&path).unwrap()));
        }
    }
    out.sort_by(|a, b| a.0.cmp(&b.0));
    out
}

fn read_app_js() -> String {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("static/app.js");
    fs::read_to_string(path).unwrap()
}

fn read_app_css() -> String {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("static/app.css");
    fs::read_to_string(path).unwrap()
}

fn defined_cc_classes() -> std::collections::HashSet<String> {
    let css = read_app_css();
    let mut set = std::collections::HashSet::new();
    let bytes = css.as_bytes();
    let mut i = 0;
    while i + 4 < bytes.len() {
        if bytes[i] == b'.' && &bytes[i + 1..i + 4] == b"cc-" {
            let start = i + 1;
            let mut end = start + 3;
            while end < bytes.len()
                && (bytes[end].is_ascii_alphanumeric() || bytes[end] == b'-' || bytes[end] == b'_')
            {
                end += 1;
            }
            set.insert(css[start..end].to_string());
            i = end;
        } else {
            i += 1;
        }
    }
    set
}

/// Extract every `<tag ...>` opening tag slice from HTML.
fn extract_tags<'a>(html: &'a str, tag: &str) -> Vec<&'a str> {
    let needle = format!("<{tag}");
    let mut out = Vec::new();
    let mut rest = html;
    while let Some(pos) = rest.find(&needle) {
        let after = &rest[pos + needle.len()..];
        if after
            .as_bytes()
            .first()
            .is_some_and(|b| b.is_ascii_whitespace() || *b == b'>')
            && let Some(end) = after.find('>')
        {
            out.push(&rest[pos..=pos + needle.len() + end]);
            rest = &after[end + 1..];
            continue;
        }
        rest = after;
    }
    out
}

fn attr_value<'a>(tag: &'a str, attr: &str) -> Option<&'a str> {
    let needle = format!("{attr}=\"");
    let pos = tag.find(&needle)?;
    let rest = &tag[pos + needle.len()..];
    let end = rest.find('"')?;
    Some(&rest[..end])
}

#[test]
fn static_templates_and_js_forbid_native_dialogs_inline_handlers_cdn_and_bloat() {
    let forbidden = [
        "confirm(",
        "alert(",
        "prompt(",
        "onclick=",
        "onsubmit=",
        "onchange=",
        "javascript:",
        "dropdown-item",
        "⋯",
        "alert-info",
        "cc-lead",
        "<footer",
        "<p>",
        "<p ",
        "https://",
        "http://",
        "cdn.jsdelivr",
        "unpkg.com",
        "cdnjs.",
    ];

    for (name, src) in read_templates() {
        for pat in forbidden {
            assert!(
                !src.contains(pat),
                "template {name} violates page rules by containing forbidden token `{pat}`"
            );
        }
        // Only external <script src="/static/..."> allowed; never inline <script>
        assert!(
            !src.contains("<script>"),
            "template {name} contains inline <script>"
        );
        // Every console page (not base.html or login.html) must carry tour attributes
        if name != "base.html" && name != "login.html" {
            assert!(
                src.contains("data-tour="),
                "console template {name} is missing data-tour"
            );
            assert!(
                src.contains("data-tour-text=\"{{ t.tour_"),
                "console template {name} must place tour help text in i18n t.tour_*"
            );
        }
    }

    let js = read_app_js();
    for pat in ["confirm(", "alert(", "prompt(", "https://", "http://"] {
        assert!(
            !js.contains(pat),
            "static/app.js violates page rules by containing `{pat}`"
        );
    }
}

async fn seed_all_pages(env: &TestEnv) {
    env.state
        .config_repo
        .put_source(
            SourceConfig {
                name: "ora_mfga".into(),
                kind: "oracle".into(),
                source_group: Some("mfg".into()),
                dsn: "127.0.0.1:11521/FREEPDB1".into(),
                username: "DSE_READER".into(),
                secret_ref: "oracle/mfga".into(),
                timezone: "Asia/Taipei".into(),
                change_probe: true,
                enabled: true,
                default_owner: None,
                hole_suspect_after_secs: None,
            },
            None,
        )
        .await
        .unwrap();
    env.state
        .config_repo
        .put_table(
            SyncTableConfig {
                name: "lot_hist".into(),
                source: "ora_mfga".into(),
                mode: "cdc".into(),
                src_table: "MFGA.LOT_HIST".into(),
                cdc_table: Some("MFGA.LOT_HIST_CDC".into()),
                uk_cols: vec!["LOT_ID".into(), "SEQ_NO".into(), "TX_TIME".into()],
                seq_column: None,
                group_commit: "off".into(),
                two_phase_commit: false,
                paused: false,
                source_columns: vec!["QTY".into(), "STATUS".into()],
                meta_columns: MetaColumnNames::with_overrides([(MetaColumn::Seq, "dse_seq")])
                    .unwrap(),
                meta_columns_version: 1,
                max_wait_ms: None,
                tuning: Default::default(),
                cdc_capture: Default::default(),
                accept_dst_fallback_risk: false,
                accept_tied_order_risk: false,
                accept_late_commit_risk: false,
                layout: TableLayout {
                    raw_partition: Some(RawPartition::new("TX_TIME", PartitionGranularity::Day)),
                    log_retention_days: Some(30),
                },
                number_overrides: Default::default(),
                key_reconcile: Default::default(),
            },
            None,
        )
        .await
        .unwrap();
    env.state
        .config_repo
        .put_table_bootstrap(
            "lot_hist",
            &TableBootstrapStatus {
                bootstrapped_at: chrono::Utc::now(),
                log_state: "existing".into(),
                raw_state: "existing".into(),
                raw_v_state: "existing".into(),
                clean: true,
                drift_items: Vec::new(),
                warnings: Vec::new(),
                error: None,
                date_uk_cols: vec!["TX_TIME".into()],
            },
        )
        .await
        .unwrap();
    env.state
        .meta_revisions
        .append(&MetaColumnNamesRevision {
            table: "lot_hist".into(),
            version: 1,
            names: MetaColumnNames::with_overrides([(MetaColumn::Seq, "dse_seq")]).unwrap(),
            changed_by: "admin1".into(),
            changed_at_ms: 1_700_000_000_000,
            reason: Some("initial table binding".into()),
        })
        .await
        .unwrap();
    env.state
        .config_repo
        .put_schedule(
            ScheduleConfig {
                name: "reconcile_daily".into(),
                sync_table: Some("lot_hist".into()),
                job_kind: "reconcile".into(),
                cron: "0 2 * * *".into(),
                timezone: "Asia/Taipei".into(),
                misfire_policy: "run_once".into(),
                overlap_policy: "skip".into(),
                paused: false,
                params: None,
            },
            None,
        )
        .await
        .unwrap();
    env.state
        .approvals
        .request(
            "oper1",
            Role::Operator,
            DangerousAction::DataInit,
            "lot_hist",
            json!({"chunks": 16}),
            "seed data init",
        )
        .await
        .unwrap();
    env.state
        .state_store
        .save_batch(&[Checkpoint {
            table: "lot_hist".into(),
            token: 3,
            state: json!({
                "hw": 4200,
                "holes": [{ "start": 100, "end": 101, "first_seen_ms": 1000 }],
                "last_batch_id": 55,
                "applied_batch_id": 55,
                "lag_seconds": 4
            }),
        }])
        .await
        .unwrap();
    env.state
        .work_queue
        .enqueue(Split {
            id: 7001,
            job_id: 90,
            table: "lot_hist".into(),
            partition: None,
            payload: SplitPayload::Serial {
                lower: Some(1),
                upper: Some(100),
            },
            estimated_rows: Some(100),
        })
        .await
        .unwrap();
    env.state
        .leader_election
        .campaign("pod-leader-1", Duration::from_secs(60))
        .await
        .unwrap();
    env.state
        .lease_store
        .acquire("enum:lot_hist", "pod-worker-1", Duration::from_secs(60))
        .await
        .unwrap();
    env.state
        .worker_registry
        .register(
            &WorkerInfo {
                id: "pod-leader-1".into(),
                host: "node-1.intranet".into(),
                version: "0.1.0".into(),
                capabilities: vec!["cdc".into(), "snapshot".into()],
            },
            Duration::from_secs(60),
        )
        .await
        .unwrap();
    env.state
        .tokens
        .create(
            "admin1",
            Role::Admin,
            "admin1",
            "ci-readonly",
            Role::Viewer,
            Some(90),
        )
        .await
        .unwrap();
    env.state
        .config_repo
        .put_notification_channel(
            NotificationChannelConfig {
                name: "ops_hook".into(),
                kind: "webhook".into(),
                enabled: true,
                min_severity: "warning".into(),
                webhook_url: Some("http://127.0.0.1:19999/hook".into()),
                webhook_secret_ref: Some("env:DSE_WEBHOOK_SECRET".into()),
                smtp_host: None,
                smtp_port: None,
                smtp_username: None,
                smtp_password_secret_ref: None,
                smtp_from: None,
                smtp_to: vec![],
                smtp_tls: "starttls".into(),
                rate_limit_per_min: 30,
                dedup_window_secs: 300,
            },
            None,
        )
        .await
        .unwrap();
    env.state
        .table_requests
        .submit(
            "viewer1",
            Role::Viewer,
            dse_server::NewTableRequest {
                source: "ora_mfga".into(),
                oracle_owner: "MFGA".into(),
                oracle_table: "LOT_HIST".into(),
                desired_mode: "cdc".into(),
                desired_freshness: "< 5 min".into(),
                target_doris_db: Some("ods_mfg".into()),
                business_reason: "yield dashboard".into(),
                contact: "viewer1@example.local".into(),
            },
        )
        .await
        .unwrap();
}

fn assert_rendered_page_rules(route: &str, lang: &str, html: &str, is_console_page: bool) {
    // 1. Minimal text & forbidden patterns
    for pat in [
        "confirm(",
        "alert(",
        "prompt(",
        "onclick=",
        "onsubmit=",
        "<script>",
        "dropdown-item",
        "⋯",
        "alert-info",
        "cc-lead",
        "<footer",
        "<p>",
        "<p ",
    ] {
        assert!(
            !html.contains(pat),
            "rendered {route} ({lang}) violates rule: found `{pat}`"
        );
    }

    // 2. Zero external CDN assets in <link> or <script>
    for tag in extract_tags(html, "link")
        .into_iter()
        .chain(extract_tags(html, "script"))
    {
        if let Some(href) = attr_value(tag, "href").or_else(|| attr_value(tag, "src")) {
            assert!(
                href.starts_with("/static/"),
                "rendered {route} ({lang}) loads non-local asset: {href}"
            );
        }
    }

    // 3. Every <a> tag is navigation (sidebar, breadcrumb, language switcher) or .btn
    for a_tag in extract_tags(html, "a") {
        let href = attr_value(a_tag, "href").unwrap_or("");
        let cls = attr_value(a_tag, "class").unwrap_or("");
        let is_sidebar = cls.contains("cc-nav-link");
        let is_btn = cls.split_whitespace().any(|c| c == "btn");
        let is_lang = href.starts_with("/lang/");
        let is_breadcrumb_home = href == "/";
        assert!(
            is_sidebar || is_btn || is_lang || is_breadcrumb_home,
            "rendered {route} ({lang}) has plain text link (not a button/nav): {a_tag}"
        );
    }

    // 4. Every non-navigation <button type="button"> must open a modal dialog (except dismiss/offcanvas/tour)
    for btn in extract_tags(html, "button") {
        let btype = attr_value(btn, "type").unwrap_or("submit");
        if btype != "button" {
            continue;
        }
        let is_dismiss = btn.contains("data-bs-dismiss=");
        let is_offcanvas = btn.contains("data-bs-toggle=\"offcanvas\"");
        let is_tour = btn.contains("data-tour-start");
        if is_dismiss || is_offcanvas || is_tour {
            continue;
        }
        assert!(
            btn.contains("data-bs-toggle=\"modal\""),
            "rendered {route} ({lang}) has non-nav button that does NOT open a modal: {btn}"
        );
        let target = attr_value(btn, "data-bs-target")
            .unwrap_or_else(|| panic!("modal button missing data-bs-target on {route}: {btn}"));
        let modal_id = target.strip_prefix('#').expect("target must start with #");
        assert!(
            html.contains(&format!("id=\"{modal_id}\"")),
            "rendered {route} ({lang}) modal button targets missing #{modal_id}"
        );
    }

    // 5. Every POST form carries hidden _csrf
    for (idx, chunk) in html.split("<form method=\"post\"").enumerate() {
        if idx == 0 {
            continue;
        }
        let form_end = chunk.find("</form>").unwrap_or(chunk.len());
        let form_body = &chunk[..form_end];
        assert!(
            form_body.contains("name=\"_csrf\""),
            "rendered {route} ({lang}) has POST form missing _csrf hidden field"
        );
    }

    // 6. Console pages must have guided tour steps with non-empty text
    if is_console_page {
        assert!(
            html.contains("data-tour-start"),
            "rendered {route} ({lang}) missing tour button"
        );
        assert!(
            html.contains("data-tour=\"1\""),
            "rendered {route} ({lang}) missing data-tour=\"1\""
        );
        assert!(
            html.contains("data-tour-text=\""),
            "rendered {route} ({lang}) missing data-tour-text"
        );
        assert!(
            html.contains("aria-current=\"page\""),
            "rendered {route} ({lang}) missing aria-current=\"page\" on active nav/breadcrumb"
        );
    }

    // 7. Every cc-* CSS class used in class="..." must be defined in static/app.css
    let css_classes = defined_cc_classes();
    for tag in extract_tags(html, "span")
        .into_iter()
        .chain(extract_tags(html, "div"))
        .chain(extract_tags(html, "td"))
        .chain(extract_tags(html, "th"))
        .chain(extract_tags(html, "table"))
        .chain(extract_tags(html, "a"))
        .chain(extract_tags(html, "button"))
    {
        if let Some(cls_attr) = attr_value(tag, "class") {
            for cls in cls_attr.split_whitespace() {
                if cls.starts_with("cc-") {
                    assert!(
                        css_classes.contains(cls),
                        "rendered {route} ({lang}) uses undefined CSS class `{cls}` in {tag}"
                    );
                }
            }
        }
    }

    // 8. Every <table> inside <main> must be wrapped in a table-responsive container
    if let Some(main_start) = html.find("<main") {
        let main_html = &html[main_start..];
        let table_count = main_html.matches("<table").count();
        let wrapper_count = main_html.matches("table-responsive").count();
        assert!(
            wrapper_count >= table_count,
            "rendered {route} ({lang}) has {table_count} <table> elements in <main> but only {wrapper_count} table-responsive wrappers"
        );
    }

    // 9. Every <label> must either carry for="..." matching an id on the page, or wrap an <input>
    let mut rest = html;
    while let Some(pos) = rest.find("<label") {
        let after = &rest[pos + 6..];
        if !after
            .as_bytes()
            .first()
            .is_some_and(|b| b.is_ascii_whitespace() || *b == b'>')
        {
            rest = after;
            continue;
        }
        let open_end = after.find('>').unwrap_or(after.len());
        let open_tag = &rest[pos..=pos + 6 + open_end];
        let inner = &after[open_end + 1..];
        let close_pos = inner.find("</label>").unwrap_or(inner.len());
        let label_body = &inner[..close_pos];
        if let Some(target_id) = attr_value(open_tag, "for") {
            assert!(
                html.contains(&format!("id=\"{target_id}\"")),
                "rendered {route} ({lang}) has <label for=\"{target_id}\"> with no matching id"
            );
        } else {
            assert!(
                label_body.contains("<input")
                    || label_body.contains("<select")
                    || label_body.contains("<textarea"),
                "rendered {route} ({lang}) has unassociated <label> without for= or wrapped control: {open_tag}"
            );
        }
        rest = &inner[close_pos..];
    }

    // 10. Destructive modals (reject, revoke, cancel-job, emergency) must use cc-modal-danger
    for div in extract_tags(html, "div") {
        let Some(id) = attr_value(div, "id") else {
            continue;
        };
        let is_destructive = id.starts_with("modal-reject-")
            || id.starts_with("modal-revoke-")
            || id.starts_with("modal-cancel-job-")
            || id == "modal-emergency-exec";
        if is_destructive {
            let cls = attr_value(div, "class").unwrap_or("");
            assert!(
                cls.contains("cc-modal-danger"),
                "rendered {route} ({lang}) destructive modal #{id} missing cc-modal-danger"
            );
        }
    }
}

#[tokio::test]
async fn rendered_all_pages_obey_page_rules_in_zh_tw_and_en() {
    let env = TestEnv::new().await;
    seed_all_pages(&env).await;
    let (admin_c, admin_csrf) = env.login_as("admin1", "Pass1234!").await;

    let console_routes = [
        "/",
        "/tables",
        "/tables/lot_hist/meta",
        "/meta",
        "/sources",
        "/schedules",
        "/dq",
        "/jobs",
        "/cluster",
        "/approvals",
        "/notifications",
        "/audit",
        "/users",
        "/tokens",
        "/requests",
        "/requests/new",
        "/requests/1",
    ];

    for (lang_code, html_lang, expected_title_word) in [
        ("zh-TW", "lang=\"zh-Hant\"", "主控台"),
        ("en", "lang=\"en\"", "Console"),
    ] {
        // Check /login
        let login_resp = env
            .get("/login", Some(&format!("dse_lang={lang_code}")))
            .await;
        assert_eq!(login_resp.status(), StatusCode::OK);
        let login_html = body_text(login_resp).await;
        assert!(login_html.contains(html_lang));
        assert!(login_html.contains(expected_title_word));
        assert_rendered_page_rules("/login", lang_code, &login_html, false);
        if lang_code == "zh-TW"
            && let Some(start) = login_html.find("<div class=\"cc-login\">")
        {
            let slice = &login_html[start..];
            let snippet: String = slice.chars().take(360).collect();
            println!("=== SNIPPET /login ===\n{snippet}\n");
        }

        // Check every console page
        let cookie = format!("{admin_c}; dse_lang={lang_code}");
        for route in console_routes {
            let resp = env.get(route, Some(&cookie)).await;
            assert_eq!(
                resp.status(),
                StatusCode::OK,
                "GET {route} ({lang_code}) failed"
            );
            let html = body_text(resp).await;
            assert!(
                html.contains(html_lang),
                "{route} ({lang_code}) missing {html_lang}"
            );
            assert!(
                html.contains(expected_title_word),
                "{route} ({lang_code}) missing localized app name"
            );
            assert_rendered_page_rules(route, lang_code, &html, true);
            if route == "/tables" {
                assert!(
                    html.contains("name=\"raw_partition_column\""),
                    "{route} ({lang_code}) missing raw_partition_column"
                );
                assert!(
                    html.contains("name=\"raw_partition_granularity\""),
                    "{route} ({lang_code}) missing raw_partition_granularity"
                );
                assert!(
                    html.contains("name=\"log_retention_days\""),
                    "{route} ({lang_code}) missing log_retention_days"
                );
                assert!(
                    html.contains("DataInit") && html.contains("2.3.1"),
                    "{route} ({lang_code}) missing layout edit DataInit / runbook 2.3.1 notice"
                );
            }
            if route == "/tables/lot_hist/meta" {
                assert!(
                    html.contains("TX_TIME (day)"),
                    "{route} ({lang_code}) missing current raw_partition layout"
                );
                assert!(
                    html.contains("lot_hist-log-retention"),
                    "{route} ({lang_code}) missing log retention schedule name"
                );
            }
            if lang_code == "zh-TW"
                && let Some(start) = html.find("<main class=\"cc-main\">")
            {
                let slice = &html[start..];
                let snippet: String = slice.chars().take(360).collect();
                println!("=== SNIPPET {route} ===\n{snippet}\n");
            }
        }

        // Also check rendered /approvals/preview response obeys all page rules
        let pv_body = form_encode(&[
            ("_csrf", &admin_csrf),
            ("action", "Replay"),
            ("target_table", "lot_hist"),
            ("params", r#"{"from_batch":10}"#),
            ("reason", "replay preview check"),
        ]);
        let pv_resp = env
            .post_form("/approvals/preview", &pv_body, Some(&cookie))
            .await;
        assert_eq!(pv_resp.status(), StatusCode::OK);
        let pv_html = body_text(pv_resp).await;
        assert_rendered_page_rules("/approvals/preview", lang_code, &pv_html, true);
    }

    // Verify /lang/en and /lang/zh-TW switcher sets cookie and redirects cleanly
    let sw = env.get("/lang/en", Some(&admin_c)).await;
    assert_eq!(sw.status(), StatusCode::SEE_OTHER);
    let set_cookie = sw
        .headers()
        .get("set-cookie")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    assert!(set_cookie.contains("dse_lang=en"));
}

#[tokio::test]
async fn role_visibility_source_identity_notice_and_flash_ux() {
    let env = TestEnv::new().await;
    seed_all_pages(&env).await;

    // 1. Operator on /notifications must NOT see Actions column or admin-only modals
    let (oper_c, oper_csrf) = env.login_as("oper1", "Pass1234!").await;
    let notif_resp = env
        .get("/notifications", Some(&format!("{oper_c}; dse_lang=en")))
        .await;
    assert_eq!(notif_resp.status(), StatusCode::OK);
    let notif_html = body_text(notif_resp).await;
    assert!(
        !notif_html.contains("modal-create-channel"),
        "operator must not see create-channel modal"
    );
    assert!(
        !notif_html.contains("modal-edit-channel-"),
        "operator must not see edit-channel modal"
    );
    assert!(
        !notif_html.contains("cc-w-act"),
        "operator must not see empty Actions column on /notifications"
    );

    // 2. Viewer on /tokens must only see viewer role option (no privilege escalation options)
    let (view_c, _) = env.login_as("viewer1", "Pass1234!").await;
    let tok_resp = env
        .get("/tokens", Some(&format!("{view_c}; dse_lang=en")))
        .await;
    assert_eq!(tok_resp.status(), StatusCode::OK);
    let tok_html = body_text(tok_resp).await;
    assert!(tok_html.contains("<option value=\"viewer\">viewer</option>"));
    assert!(
        !tok_html.contains("<option value=\"admin\">"),
        "viewer must not see admin option in create-token role selector"
    );
    assert!(
        !tok_html.contains("<option value=\"operator\">"),
        "viewer must not see operator option in create-token role selector"
    );

    // 3. /sources edit modal for source with attached table shows identity-protection notice
    for lang_code in ["zh-TW", "en"] {
        let src_resp = env
            .get("/sources", Some(&format!("{oper_c}; dse_lang={lang_code}")))
            .await;
        assert_eq!(src_resp.status(), StatusCode::OK);
        let src_html = body_text(src_resp).await;
        assert!(
            src_html.contains("alert-warning") && src_html.contains("SwitchSource"),
            "/sources ({lang_code}) missing identity-protection notice in edit modal"
        );
        assert!(
            src_html.contains("lot_hist"),
            "/sources ({lang_code}) edit modal should list attached table lot_hist"
        );
    }

    // 4. Invalid hole_suspect_after_secs on POST /sources renders HTML alert (not raw plain text / Debug)
    let bad_src = form_encode(&[
        ("_csrf", &oper_csrf),
        ("name", "bad_src"),
        ("kind", "oracle"),
        ("dsn", "127.0.0.1:1521/XE"),
        ("username", "U"),
        ("secret_ref", "env:S"),
        ("timezone", "Asia/Taipei"),
        ("hole_suspect_after_secs", "not_a_number"),
    ]);
    let bad_resp = env
        .post_form(
            "/sources",
            &bad_src,
            Some(&format!("{oper_c}; dse_lang=en")),
        )
        .await;
    assert_eq!(bad_resp.status(), StatusCode::BAD_REQUEST);
    let bad_html = body_text(bad_resp).await;
    assert!(
        bad_html.contains("role=\"alert\"") && bad_html.contains("alert-danger"),
        "POST /sources validation error must render console HTML alert"
    );
    assert!(
        !bad_html.contains("InvalidInput(") && !bad_html.contains("Backend("),
        "flash error must never leak raw Rust Debug formatting"
    );
}

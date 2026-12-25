# Security review of dse-server and dse-cli (2026-12-19)

## Confirmed and fixed (each test failed before its fix)

Approval findings (crates/dse-server/src/approval.rs):
1. A Replay with no start, or with an unparseable start, skipped the purge guard. `from_time: "yesterday"` or `from_serial: "12"` were treated as absent. The console request path (web.rs) never checked the guard at all.
   - Fix: `check_replay_guard_params(store, table, params, epoch)` now always calls the guard, passes the epoch through `with_serial_epoch` (current epoch from the checkpoint), and rejects unparseable values.
   - `ApprovalService` checks the guard both on request and on approval, so all API and console paths are covered. The duplicate per-handler checks in api.rs were removed.
   - Test: `approval::tests::replay_is_checked_against_the_purge_guard_and_bad_starts_are_rejected`.
2. The two-person rule compared exact strings, so `alice` could approve a request by ` alice` or `ALICE`.
   - Fix: compare `canonical_principal` (trimmed, ASCII lowercase).
   - Test: `self_approval_is_refused_for_the_same_principal_in_another_spelling`.
3. Requests had no expiry.
   - Fix: requests now expire after `DSE_APPROVAL_TTL_DAYS` / `--approval-ttl-days` (default 7). On an approval attempt an expired request moves to a new `ApprovalStatus::Expired` and is refused; the audit result is `denied:expired`.
   - Test: `expired_requests_cannot_be_approved`.
4. If enqueue failed, the request stayed ApprovedExecuted with no job.
   - Fix: the request is rolled back to Pending (audit `failed:enqueue:rolled_back_to_pending`) and can be approved again.
   - Test: `failed_enqueue_leaves_the_request_pending_and_retryable`.
5. Fixed (2026-12-19): the server now computes the real Doris purge preview when a purge is requested and again when it is approved (crates/dse-server/src/purge_preview.rs).
   - It builds the same request the worker builds (binding, meta columns, fixed cutoff, `LogApplyCoverage` from the table checkpoint in the StateStore the server already has) and calls `DorisPurgeClient::preview_at` (`dse-server` needs `DSE_DORIS_MYSQL_*`; the source time zone is used for raw partitions).
   - Result in `params.preview` (and so in the `/api/v1/approvals` responses and the approvals page): `partitions` (names, what the worker enforces), `partition_details` with row counts, `cutoff`, `effective_cutoff`, `clamp` (applied hw, lowest open hole, epoch), `epoch_scope`, `estimated_rows`, `computed_at`. `POST /api/v1/purge/preview` and the console preview also return it (`computed_purge_preview`). A preview typed by the operator is always replaced.
   - At approval the preview is recomputed with the cutoff fixed at submission. If it would act on any partition not in the stored preview, change the epoch scope or the table, or (lightweight delete) raise the cutoff or the row count, the approval is refused with a message that the requester must resubmit (audit `denied:purge_preview`); the request stays pending. A smaller set is approved as the smaller set, and the submitted cutoff is written into `before_time` / `before_serial` so the worker runs exactly that cutoff.
   - Tests: `purge_preview::tests::{submit_computes_and_stores_the_preview_over_operator_typed_values, approving_an_unchanged_set_pins_the_submitted_cutoff, approval_is_refused_when_the_set_grew_and_never_widened_when_it_shrank, clamp_from_high_watermark_and_lowest_hole_is_applied_and_recorded, epoch_change_between_submit_and_approve_is_refused, log_purge_without_a_checkpoint_cannot_be_submitted, lightweight_delete_may_not_gain_rows_or_a_higher_cutoff}` (fake previewer) and the live Doris IT `live_doris_purge_preview_at_submit_and_approval` (crates/dse-server/tests/purge_preview_it.rs).
   - Still open: a server without `DSE_DORIS_MYSQL_HOST` has no previewer and keeps the old behaviour (operator params only; the worker still enforces the fixed cutoff). Oracle CDC and backup purges have no Doris preview. `emergency_execute` does not compute one. *(Resolved later on 2026-12-19: the worker now enforces `preview.partitions` for `dynamic_partition_ttl` as well, and both server and worker share `dse_purge_doris::build_doris_purge_request`; see `docs/reviews/2026-12-19-purge-jobs-dq-state.md`.)*

Security review (tests in crates/dse-server/tests/security_review.rs):
6. `/api/v1/jobs` returned every work item and lease (`list_*(0)` means unlimited).
   - Fix: `?limit=` (default 500, at most 5000; 0 or above the cap returns 400) plus `truncated` in the response.
   - Test: `jobs_list_is_bounded_and_reports_truncation`.
7. Unmatched request paths were used as the `path` label of `dse_http_requests_total`. Any unauthenticated client could create an unbounded number of metric series (memory and scrape size).
   - Fix: such requests are labelled `<unmatched>`.
   - Test: `unmatched_paths_do_not_create_metric_series`.
8. Console and API responses had no Cache-Control.
   - Fix: they now carry `Cache-Control: no-store`; static assets keep their own caching.
   - Test: `console_pages_are_not_cacheable`.
9. `/lang/{lang}` redirected to the Referer path even when it started with `/\host` or contained control characters, which browsers turn into `//host` (open redirect). Low severity, because an attacker cannot easily make a victim's browser send such a Referer.
   - Fix: those paths now fall back to `/`.
   - Test: `language_switch_does_not_redirect_off_site`.
10. Pre-existing test breakage: the `pg_it` test `pg_console_end_to_end_config_checkpoints_jobs_cluster_and_reload` was stale. Since round 2, an approval writes its `approval:{id}` record, so the expected config version is now `v_after + 1`. It was probably not run without DSE_PG_URL.

## Follow-up round (2026-12-19, decision: option (a))

Each fix below has a test that failed with the fix switched off. Tests are in crates/dse-server/tests/security_review.rs unless noted.

11. **Single-admin bypass of the two-person rule through API tokens** (was "confirmed, not fixed").
    - Rule: a token acts only as its owner. Submitting a request that needs approval (`POST /api/v1/approvals`, `/api/v1/replay/submit`, `/api/v1/meta/tables/{name}/rename`) and approving one need a token minted by its owner (`ApiTokenRecord::is_self_minted`: canonical `created_by` equals `owner_user`). Other tokens get `403 delegated_token_forbidden` there and keep working everywhere else.
    - A delegated admin token also cannot mint tokens (`POST /api/v1/tokens`). Otherwise admin1 could use a token minted for admin2 to mint a token that counts as self-minted by admin2.
    - Self-service minting, role at most the user's own:
      - `POST /api/v1/tokens/self` takes username and password, never a Bearer token, and shares the login lockout;
      - the console `/tokens` page is open to every role; non-admins see, mint and revoke only their own tokens;
      - CLI `dse token create --username U (--password-file F | --password-env VAR) --name N [--role R]`.
    - Tests:
      - `admin_cannot_self_approve_through_a_token_minted_for_another_user`;
      - `delegated_tokens_cannot_submit_dangerous_action_requests`;
      - `delegated_admin_token_cannot_mint_tokens`;
      - `self_service_endpoint_mints_owned_tokens_up_to_the_user_role`, `self_service_endpoint_shares_the_login_lockout`, `console_tokens_page_is_self_service_for_every_role`;
      - in dse-cli e2e: `e2e_self_minted_tokens_are_required_for_submit_and_approve` and `e2e_token_create_checks_password_and_role_cap`.
    - Updated flows: the dse-cli e2e `issue_token` helper now mints through `dse token create`. dse-systest `operator_flow_it.rs` mints the approver token the same way, in both two-person flows. rbac_matrix now expects `/tokens` to be open to all roles, minting for another user to be forbidden, and minting for oneself to return 201.
    - Remaining: an admin can still create a second account and approve with it; this shows in the audit as `user.create`, and docs/deploy.md 6.1 says to check it.
12. **`/metrics` scanned the work queue and every table on each unauthenticated scrape** (web.rs `metrics_endpoint`).
    - Fix: the runtime snapshot is cached and rescanned at most every 15 s (`AppState::metrics_refresh`). The lock is held during the scan, so concurrent scrapes trigger one scan. HTTP counters stay live.
    - Test: `metrics_scrapes_are_served_from_a_cached_snapshot`.
13. **Cookies had no `Secure` attribute.**
    - Fix: `DSE_COOKIE_SECURE` (true/false), or by default on when `DSE_PUBLIC_URL` is `https://`. The response middleware adds `; Secure` to every `Set-Cookie`. dse-server warns at startup when it binds a non-loopback address without it.
    - Tests: `cookie_secure_defaults_on_for_https_public_urls`, `cookies_carry_secure_when_enabled`.
14. **Login lockout was keyed by username only and the map was unbounded.**
    - Fix: the key is username plus the TCP peer IP (`login_limit_key`; main serves with `into_make_service_with_connect_info`; `X-Forwarded-For` is not trusted). The map holds at most 10,000 keys: stale entries go first, then the oldest unlocked one, and a locked key goes only when every key is locked.
    - Tests: `login_lockout_is_per_username_and_client_ip`, `login_limiter_map_is_bounded_and_keeps_locks`.
15. **`/api/v1/approvals` and the console list had no limit.**
    - Fix: keyset paging, newest first.
      - The new `ApprovalStore::list_page(before, limit)` has in-memory and PG implementations (`WHERE id < $1 ORDER BY id DESC LIMIT $2`).
      - API: `?limit=` (default 100, at most 1000) and `?before=`. The body stays a JSON array, and the `x-dse-next-before` header gives the next cursor.
      - Console: 50 per page with older and newest links.
      - CLI: `approvals list --limit --before`.
    - Tests: `approvals_list_is_paged_in_api_and_console`, the `list_page` assertions in pg_it `pg_approval_store_persists_two_person_rule_atomic_conflict_and_emergency`, and e2e `e2e_approvals_list_pages`.
16. **Webhook URLs were visible to every role.**
    - Fix: roles that cannot edit channels (viewer, approver) see only `scheme://host/<redacted>` in `GET /api/v1/notifications` and on the console notifications page.
    - Config export contains no notification channels, so there was nothing to redact there; the test asserts that.
    - Tests: `webhook_urls_are_redacted_for_roles_below_operator`, `redact_url_keeps_scheme_and_host_only`.
17. **dse-cli sent the token over `http://` to any host.**
    - Fix: `check_server_transport` refuses `http://` to a non-loopback host with exit 2 unless `--insecure` is given, which prints a warning. This also covers `dse token create`, which sends a password.
    - Tests: e2e `e2e_cli_refuses_plain_http_to_non_loopback_servers` and the unit test `server_transport_check_allows_tls_loopback_and_explicit_insecure`.
18. **Secrets as flags.** `--session-secret` and `--bootstrap-admin-password` still work but print a warning that names the env var to use.
    - Test: `secret_flags_print_a_warning`, which runs the binary.

## Suspected (not proven or by design)
- `SyncTableConfig` does not validate `src_table`, `cdc_table`, `uk_cols` or `seq_column` as identifiers. They are validated and quoted where SQL is built (dse-source-oracle `quote_ident`, the Doris DDL builders), so this is not an injection, only a late failure.
- The Helm chart does not set `DSE_PUBLIC_URL` or `DSE_COOKIE_SECURE` yet (outside this task's ownership). Behind a TLS ingress, set one of them.（已在 f8d059e 修正）

## Checked and fine
- Every `/api/v1` route requires a Bearer token; permissions are checked per handler (map in this review).
- Console POSTs check CSRF in constant time, and sessions re-read the user (role and enabled) on every request.
- Tokens and sessions are stored as SHA-256 hashes; audit entries never contain plaintext tokens.
- The CSP, nosniff, X-Frame-Options and Referrer-Policy headers are set.
- `/static/{file}` serves a fixed whitelist, so there is no path traversal.
- The server binds 127.0.0.1 by default, and dev compose maps every port to 127.0.0.1.
- Sources and notification channels hold only secret references, and raw DSN credentials are rejected.
- JSON bodies use axum's default 2 MB limit, and the audit tail is clamped to 1..1000.
- Leader RPC auth and term fencing live in dse-coord-k8s: the bearer check is constant time and stale terms get 409 (reviewed in the earlier task).

## Commands run
- `cargo fmt -p dse-server -p dse-cli -- --check`: ok.
- `cargo clippy -p dse-server -p dse-cli --all-targets --all-features -- -D warnings`: clean.
- `cargo test -p dse-server -p dse-cli`: 51 passed, 0 failed.
- `DSE_PG_URL` (from dev/.env) and `DSE_IT_REQUIRED=1`, `cargo test -p dse-server --features it --test pg_it`: 9 passed.
- `cargo build --workspace`: ok.

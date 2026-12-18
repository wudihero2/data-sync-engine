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
5. A real Doris purge preview at approval time is not done. It is not reasonable inside dse-server; what it needs is listed in docs/reviews/2026-12-19-purge-jobs-dq-state.md (fourth-round section, item 4):
   - a shared request builder moved out of dse-worker `purge_executor.rs`;
   - a Doris connection and the source time zone in dse-server;
   - a `preview_at` call at approval, with its result written into `params.preview`.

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

## Confirmed, not fixed (needs a decision)
- **Single-admin bypass of the two-person rule through API tokens** (tokens.rs:199, api.rs `require_api_auth`).
  - Only admins can create tokens, and the creator sees the plaintext. An admin can mint a token for `appr1` and approve their own request with it, or mint one for `oper1`, submit through it and approve as themselves.
  - Both were confirmed with tests. Blocking delegated tokens breaks the current CLI flow, because every e2e token is minted by admin1, so I reverted that fix.
  - Options:
    - (a) self-service tokens (role at most the user's own), and refuse dangerous-action submit and approve with tokens minted for someone else;
    - (b) store the submitting token's minter on the request and compare both minters at approval. With (b), single-admin setups can only approve in the console.
  - docs/deploy.md 6.1 documents this.

## Suspected (not proven or by design)
- `/metrics` is unauthenticated and scans every work item on each scrape (web.rs `metrics_endpoint`, `list_work_items(0)`). Repeated scrapes amplify PG load. Options: a metrics token, a cached snapshot, or a NetworkPolicy so only Prometheus can reach the port.
- The session cookie has no `Secure` flag (auth.rs:381, 453). Behind TLS, a `DSE_COOKIE_SECURE` option should add it.
- `--session-secret` and `--bootstrap-admin-password` are accepted as command-line arguments (main.rs), which other users on the host can see in `ps`. The env vars are fine; consider removing the flags or warning.
- Login lockout is keyed only by username (web.rs `login_submit`), so anyone can lock an admin out for 15 minutes. The limiter map grows with arbitrary usernames until entries expire.
- `/api/v1/approvals` (and the console list) returns all approvals without a limit. It grows over time but is only readable by authenticated users.
- Webhook URLs are visible to every role, including viewers (`/api/v1/notifications`, config export). URLs with embedded tokens (Slack- or Teams-style paths) would leak. `user:pass@` is already rejected.
- dse-cli sends the bearer token over `http://` to any host (client.rs `ApiClient::new`). Consider refusing non-loopback `http://` without `--insecure`.
- `SyncTableConfig` does not validate `src_table`, `cdc_table`, `uk_cols` or `seq_column` as identifiers. They are validated and quoted where SQL is built (dse-source-oracle `quote_ident`, the Doris DDL builders), so this is not an injection, only a late failure.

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

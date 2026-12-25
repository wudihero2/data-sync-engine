# Security review: dse-server and dse-cli (2026-12-23)

Scope: `crates/dse-server` (API, console, auth, sessions, API tokens, approvals, audit) and `crates/dse-cli`.
Follow-up to `2026-12-19-security-server-cli.md`. Method: read every route and its guards, plus targeted tests.

## Checked, no issue found
- Every `/api/v1` route calls `require_api_auth` and has a role check. Dangerous submit/approve/mint endpoints require self-minted tokens.
- Every console POST has `check_csrf` plus a role check. `/static/{file}` is a fixed whitelist, so there is no traversal. `/lang/{lang}` redirect goes through `extract_safe_relative_path`.
- Sessions and API tokens are stored as SHA-256 hashes. Cookie HMAC compare is constant time. OIDC uses state, nonce and PKCE.
- Two-person approval: canonical self-approval check, TTL, CAS transition (no replay), stored params are the ones executed.
- No SQL is built from request fields inside the server crate. Request bodies are capped at axum's 2 MB default.

## Findings

| # | Severity | Location | Finding | Status |
|---|----------|----------|---------|--------|
| 1 | Medium | `api.rs` `map_core_error` | `Error::Backend(msg)` was returned verbatim in 500 bodies and could expose DSNs, hosts or SQL. | Fixed: text is logged, response is redacted (URL userinfo, `password/secret/token/api_key` values). Unit tests `redact_tests`. |
| 2 | Low-Medium | `web.rs` `record_audit`, `api.rs` `write_audit` | Audit append errors were discarded (`let _ =`), so a failing audit store was silent. | Fixed: `tracing::error!` on failure. Proposal: fail closed for user/token/role changes and add a `dse_audit_write_failures_total` counter. |
| 3 | Low | `migrations/001_console.sql` | `dse_audit` append-only trigger covered UPDATE/DELETE only; `TRUNCATE` was allowed. | Fixed: statement-level `BEFORE TRUNCATE` trigger; `pg_it.rs` asserts TRUNCATE is rejected. |
| 4 | Low | `web.rs` `collect_runtime_metrics` | Unauthenticated `/metrics` (15 s cache) listed all work items including Done/Failed history (unbounded). | Fixed: `list_active_work_items(0)`; the loop ignored Done/Failed, so output is unchanged. No dedicated test (equivalence by inspection; existing metrics tests cover output). |
| 5 | Low | `dse-cli/src/client.rs` | reqwest followed up to 10 redirects, re-sending the bearer token. | Fixed: `redirect(Policy::none())`; e2e test `cli_does_not_follow_redirects_with_bearer_token`. |
| 6 | Medium (design) | `web.rs` `tables_edit`, `api.rs` config import | An operator alone can change `uk_cols`, `src_table`, `cdc_table`, `mode`, `source` of an existing table (audited, no approval). | Proposal: require approval once a table has a checkpoint or DataInit; reuse the DataInit/SwitchSource approval path. |
| 7 | Low | `tokens.rs` | `audit_role_difference` appends an audit row and `touch_last_used` writes on every request. | Proposal: throttle per token (about once a minute). |

## Informational
- `constant_time_eq` exits early on length mismatch (lengths are not secret).
- Session and OIDC-flow cookies share one HMAC key (no domain separation). Not exploitable, because a session needs a stored hash.
- `SessionManager::create_token` ignores the store error.
- `api_tokens_list` is unbounded (admin only). `/metrics` is unauthenticated and exposes table names.
- Console error pages still render `Backend` error text (residual of #1; authenticated users only).
- CLI does not check token file permissions.
- *(Corrected 2026-12-25)* Scheduled purge jobs derive their cutoff from `scheduled_fire_at - retention_days` (`crates/dse-worker/src/purge_executor.rs:345-352`) rather than carrying no cutoff; only approved purges require a fixed `before_time` / `before_serial` at approval time.
- SyncTableConfig identifiers are validated later in the SQL builders (open since the 2026-12-19 review).

## Follow-up (sec-follow)
- #6 fixed: identity-level table fields (everything except `group_commit`, `two_phase_commit`, `paused`, `max_wait_ms`, `source_columns`) cannot be edited by one operator. The console edit files an `UpdateTableIdentity` approval; config import returns 409 `identity_change_requires_approval`. The approved change is applied with the stored optimistic version (stale requests go back to Pending). Hook for new setters (for example `cdc-capture`): `dse_server::requires_approval(field)`, `identity_changes(old, new)` and `ApprovalService::request_identity_change`. Unknown fields count as identity-level.
- #2 closed: `dse_audit_append_failures_total` counts every failed append (`CountingAuditStore`). Approval request, approve and emergency paths audit first and fail closed (request withdrawn, approval back to Pending, nothing enqueued or applied). Low-impact console and API writes stay best-effort (logged and counted).
- #4 now has a dedicated test (`metrics_snapshot_reads_active_work_items_only`).
- Still open: #7 (per-request token audit/touch), and user/token/role admin operations are still best-effort on audit failure (only approval-gated operations fail closed).

## Follow-up 2 (sec-follow2)
- Dedicated submit path: `POST /api/v1/tables/{name}/identity-change` (body `changes`, `reason`, optional `expected_version`, `dry_run`) returns the field diff; submit files an `UpdateTableIdentity` approval (self-minted tokens only; dry runs allow delegated tokens). CLI: `dse tables identity-change NAME --set FIELD=VALUE ... [--preview] --reason ...`. The existing console table edit form already files the approval when identity fields change, so no new page was needed.
- User, role, enable/disable and token create/revoke now fail closed on audit failure (audit row first for users, roles, token revoke; a token whose audit row fails is revoked at once). A later failure of the operation is recorded as `failed:<reason>`. OIDC auto-provisioning (`user.create`, `user.role` at sign-in) and per-request token role-difference rows remain best-effort.
- `pg_it` (the `server` live chunk) ran and passed, including the `TRUNCATE dse_audit` rejection from the first review.

# Doris transport, first part

`Doris` provides MySQL SQL access, alive-BE discovery and round-robin HTTP
Stream Load. Normal loads buffer encoded bytes and send Content-Length. HTTP
connect, read and total timeouts are configurable. Discovery accepts an explicit
address mapping for deployments with NAT; production can preserve advertised
addresses. MySQL socket discovery is disabled for Doris compatibility.

`LoadMode` permits only Off, TwoPhase or Sync. Sync omits the custom label header
and cannot enable 2PC. Every call generates a fresh trace label; labels never
deduplicate retries. Metadata columns such as `__label` and `__written_at` are
provided by the engine in the input batch, not synthesized by the encoders.
For sync mode, use the engine's row-level `__label` to trace data rather than
the server's group-commit label. CSV uses comma separators, double-quote enclosure,
backslash escaping and unquoted `\N` for NULL; quoted literal `\N`, empty strings,
newlines and Unicode are covered by a live roundtrip. CSV+zstd and JSON lines
share the Arrow encoder interface.

Two-phase load returns a transaction ID; `finish_transaction` commits or aborts
it. Commit acceptance does not imply immediate visibility. Unknown transport
outcomes are returned without hidden retries, and the engine must reconcile
2PC state before retrying. `apply_oom` feeds MEM_LIMIT_EXCEEDED into core AIMD.

`drain_table` returns an exclusive guard, waiting for active HTTP uploads and
preventing new ones while held. The engine must also settle outstanding 2PC
transactions before swapping a table. Legacy chunked upload cancellation uses
`abort_chunked_upload`, which writes invalid chunk framing before closing; this
is separate from the normal Content-Length upload path. Dropping an arbitrary
load future is not a guarantee of transaction rollback.

The `it` test uses only a random `dse_it_...` database and force-drops that exact
database after success or an assertion failure. It verifies every encoder,
commit/abort visibility, sync visibility, fresh-label duplicate-key retries,
drain exclusion, and PREPARE-to-ABORTED cancellation without PRECOMMITTED.

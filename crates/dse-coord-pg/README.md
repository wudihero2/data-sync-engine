# PostgreSQL coordination

Construct `PgCoord::new(pool)` to apply the embedded initial migration in the
pool's `search_path`. Migration startup is serialized with a schema-scoped
transaction advisory lock. `from_pool` attaches another pool after migration.

All lease times use PostgreSQL `now()`. Tokens come from a database sequence;
gaps are expected, including on unsuccessful acquisitions. Released lease rows
remain, preserving fencing history. Queue candidates use largest estimated row
count first, unknown estimates count as zero, and row locks use `SKIP LOCKED`.
Done and terminally failed work are retained and never leased again. Scope slot
limits are immutable after creation; inconsistent caller limits return Conflict.
Slot leases share the lease table in a separate key namespace, with one scope
row lock serializing slot allocation. Config updates and the global version
counter commit together; `watch` uses the core polling implementation.

Integration tests require `DSE_PG_URL` and feature `it`. Each creates and drops
its own schema; the database role needs schema creation privileges. Tests print
a skip message when the variable is absent. Expiry conformance waits on real
server time, taking approximately 20 seconds. The contention test uses twenty
independent single-connection pools. No database is needed to build.

# PostgreSQL checkpoints

`PgStateStore::new(pool)` applies the embedded initial migration to the pool's
`search_path`, serialized by a schema-scoped transaction advisory lock.
Checkpoint tokens use NUMERIC(20,0) so the full unsigned 64-bit token domain is
preserved. Writes use an upsert guarded by `stored.token <= incoming.token`.

`save_batch` locks tables in sorted order and commits all entries together;
a stale token rolls back the transaction. Both strict guarantees apply, and
the core `save_batch_report` adapter reports transaction outcomes per table.

Run integration tests with feature `it` and `DSE_PG_URL`. The test creates an
isolated schema and runs the common suite, which also invokes the strict suite.
The connection role needs schema creation privileges. An unset URL skips the
test with a message. Builds use runtime queries and need no database.

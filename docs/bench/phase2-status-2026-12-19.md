# Phase 2 status (2026-12-19, stopped for quota)

Base commit: d740249. Everything below is uncommitted in the working tree.

## Done (tested; not yet clippy-checked)

- `crates/dse-store-sqlite/src/coord.rs` (new): `SqliteCoord`, obtained with `SqliteDb::coord()`. It implements `LeaseStore`, `LeaderElection`, `WorkQueue`, `TriggerDedup`, `ConcurrencyLimiter`, `WorkerRegistry` and `RuntimeInspector` with the PG coordination semantics:
  - every write is one `BEGIN IMMEDIATE` transaction;
  - fencing tokens come from the `dse_fence` counter;
  - times use the host clock in microseconds;
  - `advance_clock()` is a hidden test clock offset.
- `crates/dse-store-sqlite/src/lib.rs`: `pub mod coord`, `pub use coord::SqliteCoord`, and `COORD_SCHEMA` created in `open_with`.
- `crates/dse-store-sqlite/tests/sqlite.rs`: two new tests.
  - `sqlite_coordination_passes_the_conformance_suites`: the lease, leader, queue, limiter, registry, dedup and inspector suites.
  - `two_pools_share_leadership_and_the_work_queue`: two pools on one file get exactly one leader, and 40 splits are leased exactly once.
- `cargo test -p dse-store-sqlite`: 9/9 pass.

## Not started or half-done

1. Run `cargo clippy -p dse-store-sqlite --all-targets -- -D warnings` (not yet run).
2. Server local mode: in `crates/dse-server/src/store_select.rs`, when `cfg.mode == StoreMode::Local` and `DSE_SQLITE_PATH` is set, build `Coord` from `b.sqlite().await?.coord()` instead of `b.local()`. The meta and state defaults for local with a SQLite path should become `sqlite`.
3. Worker local mode: in `crates/dse-worker/src/stores.rs`, the `CoordMode::Local` branch still uses the in-memory `Local` for everything.
   - Use `SqliteDb::open(sqlite_path).coord()` for coordination.
   - Use `open_meta_stores` for config.
   - Add `StateStoreMode::Sqlite` to the worker config (`crates/dse-worker/src/config.rs`) and build `db.state_store()` for it.
   - Keep the in-memory `Local` when no SQLite path is set (tests and dev).
4. Leader snapshot store on the metaStore abstraction. Finding: the k8s leader saves its snapshot every 5 s (`DEFAULT_SNAPSHOT_INTERVAL`) through the routed ConfigStore (`crates/dse-worker/src/runtime.rs:641`, `ConfigSnapshotStore`). Each save bumps `config_version`, so every pod sees a config change every 5 s.
   - Planned fix: a `MetaBlobStore` trait in dse-core (`load(key)`, `save(key, expected_version, value)` with CAS and no global version bump), implemented for pg, doris, s3, sqlite and in-memory.
   - Expose it on `MetaBackends`, and have the leader write it directly; the term check in `ConfigSnapshotStore::save` stays.
5. Matrix e2e test, `scripts/matrix.sh` and `docs/bench/matrix-<date>.md`.
   - Coverage: coordination {pg, k8s} × metaStore {pg, doris, s3} × stateStore {pg, doris, s3}, plus local+sqlite.
   - The k8s rows run on k3s; ask the coordinator to turn k3s on. Reuse `scripts/k8s-e2e.sh`.
   - Check `pgrep -f run-oracle-it` before each live run, because another worker also runs live tests.
6. Docs: mention local coordination on SQLite in `docs/deploy.md` and `docs/architecture.md` 6.1 once items 2 and 3 land.

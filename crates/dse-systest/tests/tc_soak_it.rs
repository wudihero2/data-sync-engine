#![cfg(feature = "it")]
//! Tier 2 soak & chaos harness for sequence-free CDC time capture (`DSE_IT_TC_SOAK=1`).
//!
//! Exercises:
//! 1. Oracle workload driver using the no-sequence trigger templates from
//!    `dev/spikes/cdc-time-capture/templates/` (mix of U-only and B+U with PK changes,
//!    concurrent DML sessions, long transactions, rollbacks, bursts, rate cap).
//! 2. Chunked, bounded verifier comparing every Oracle business table against Doris
//!    `raw_v` by key set and per-row canonical FNV-1a hash.
//! 3. Opt-in chaos hooks (worker kill/restart, Oracle session drop, brief `doris-be`
//!    pause/unpause on `colima-qemu`).
//!
//! Off by default (`DSE_IT_TC_SOAK=1` required). In standalone mode (the default
//! until `tc-engine` lands), fills Doris `raw_v` directly from Oracle to prove the
//! driver, triggers, and verifier end to end under 60 s.
//!
//! Run via:
//!   `scripts/systest.sh --tc-soak`
//! or directly inside the Oracle IT container:
//!   `DSE_IT_TC_SOAK=1 dev/it/run-oracle-it.sh dse-systest -- --test tc_soak_it -- --nocapture`

use mysql_async::prelude::Queryable;
use mysql_async::{OptsBuilder, Pool, PoolConstraints, PoolOpts, Row, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

const DEFAULT_TABLES: usize = 4;
const DEFAULT_DURATION_SECS: u64 = 300;
const DEFAULT_RATE_RPS: u64 = 50;
const DEFAULT_LONG_TX_SECS: u64 = 30;
const DEFAULT_BURST_ROWS: usize = 20;
const VERIFY_CHUNK_KEYS: i64 = 2_000;
const MAX_DORIS_PAUSE_SECS: u64 = 10;

#[derive(Debug, Clone)]
struct SoakEnv {
    oracle_dsn: String,
    oracle_owner: String,
    oracle_owner_pw: String,
    oracle_reader: String,
    doris_host: String,
    doris_port: u16,
    doris_user: String,
    doris_pw: String,
}

#[derive(Debug, Clone)]
struct SoakConfig {
    tables: usize,
    duration: Duration,
    rate_rps: u64,
    long_tx_duration: Duration,
    burst_rows: usize,
    seed: u64,
    standalone: bool,
    /// Opt-in worker kill/restart flag consumed once `tc-engine` spawns `dse-worker`.
    #[allow(dead_code)]
    chaos_kill_worker: bool,
    chaos_drop_oracle: bool,
    chaos_pause_doris_secs: Option<u64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TriggerKind {
    UOnly,
    BPlusU,
}

#[derive(Debug, Clone)]
struct TableSpec {
    biz_table: String,
    cdc_table: String,
    doris_table: String,
    kind: TriggerKind,
}

#[derive(Debug, Default, Clone)]
struct WorkloadStats {
    commits: u64,
    rollbacks: u64,
    long_tx_commits: u64,
    pk_changes: u64,
    bursts: u64,
    rows_inserted: u64,
    rows_updated: u64,
    rows_deleted: u64,
}

#[derive(Debug, Default, PartialEq, Eq)]
struct TableDiff {
    table: String,
    oracle_rows: usize,
    doris_rows: usize,
    chunks_scanned: usize,
    missing_in_doris: Vec<i64>,
    extra_in_doris: Vec<i64>,
    hash_mismatches: Vec<(i64, u64, u64)>,
}

impl TableDiff {
    fn is_clean(&self) -> bool {
        self.missing_in_doris.is_empty()
            && self.extra_in_doris.is_empty()
            && self.hash_mismatches.is_empty()
    }
}

fn load_env() -> Option<SoakEnv> {
    if std::env::var("DSE_IT_TC_SOAK").ok().as_deref() != Some("1") {
        return None;
    }
    let req = |k: &str| {
        std::env::var(k)
            .ok()
            .filter(|v| !v.is_empty())
            .unwrap_or_else(|| panic!("DSE_IT_TC_SOAK=1 requires env var {k}"))
    };
    Some(SoakEnv {
        oracle_dsn: req("DSE_ORACLE_DSN"),
        oracle_owner: req("DSE_ORACLE_OWNER"),
        oracle_owner_pw: req("DSE_ORACLE_OWNER_PASSWORD"),
        oracle_reader: req("DSE_ORACLE_USER"),
        doris_host: req("DSE_DORIS_MYSQL_HOST"),
        doris_port: req("DSE_DORIS_MYSQL_PORT")
            .parse()
            .expect("valid DSE_DORIS_MYSQL_PORT"),
        doris_user: req("DSE_DORIS_USER"),
        doris_pw: std::env::var("DSE_DORIS_PASSWORD").unwrap_or_default(),
    })
}

fn load_config() -> SoakConfig {
    let standalone = std::env::var("DSE_TC_SOAK_STANDALONE")
        .ok()
        .as_deref()
        .unwrap_or("1")
        != "0";
    let env_u64 = |k: &str, default: u64| {
        std::env::var(k)
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(default)
    };
    let (def_tables, def_dur, def_rps, def_long_tx) = if standalone {
        (2, 6, 25, 2)
    } else {
        (
            DEFAULT_TABLES as u64,
            DEFAULT_DURATION_SECS,
            DEFAULT_RATE_RPS,
            DEFAULT_LONG_TX_SECS,
        )
    };
    SoakConfig {
        tables: env_u64("DSE_TC_SOAK_TABLES", def_tables).max(2) as usize,
        duration: Duration::from_secs(env_u64("DSE_TC_SOAK_DURATION_SECS", def_dur).max(2)),
        rate_rps: env_u64("DSE_TC_SOAK_RATE_RPS", def_rps).max(1),
        long_tx_duration: Duration::from_secs(
            env_u64("DSE_TC_SOAK_LONG_TX_SECS", def_long_tx).max(1),
        ),
        burst_rows: env_u64("DSE_TC_SOAK_BURST_ROWS", DEFAULT_BURST_ROWS as u64).max(1) as usize,
        seed: env_u64("DSE_TC_SOAK_SEED", 42),
        standalone,
        chaos_kill_worker: std::env::var("DSE_TC_SOAK_CHAOS_KILL_WORKER")
            .ok()
            .as_deref()
            == Some("1"),
        chaos_drop_oracle: std::env::var("DSE_TC_SOAK_CHAOS_DROP_ORACLE")
            .ok()
            .as_deref()
            == Some("1"),
        chaos_pause_doris_secs: std::env::var("DSE_TC_SOAK_CHAOS_PAUSE_DORIS_SECS")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .filter(|&s| s > 0)
            .map(|s| s.min(MAX_DORIS_PAUSE_SECS)),
    }
}

fn rand_tag() -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    format!(
        "{:06X}",
        (nanos ^ (std::process::id() as u128)) as u32 & 0xFF_FFFF
    )
}

/// Deterministic xorshift64 PRNG so any soak seed is reproducible.
struct Rng(u64);
impl Rng {
    fn new(seed: u64) -> Self {
        Self(if seed == 0 {
            0x9E37_79B9_7F4A_7C15
        } else {
            seed
        })
    }
    fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }
    fn range(&mut self, upper: u64) -> u64 {
        if upper <= 1 {
            0
        } else {
            self.next_u64() % upper
        }
    }
}

fn fnv1a_row_hash(order_id: i64, lot_id: &str, status: &str, qty_cents: i64) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    let mut mix = |bytes: &[u8]| {
        for &b in bytes {
            h ^= u64::from(b);
            h = h.wrapping_mul(0x0100_0000_01b3);
        }
        h ^= 0xFF;
        h = h.wrapping_mul(0x0100_0000_01b3);
    };
    mix(&order_id.to_le_bytes());
    mix(lot_id.as_bytes());
    mix(status.as_bytes());
    mix(&qty_cents.to_le_bytes());
    h
}

fn doris_pool(env: &SoakEnv) -> Pool {
    let pool_opts = PoolOpts::default()
        .with_constraints(PoolConstraints::new(0, 4).expect("valid pool bounds"));
    let mut opts = OptsBuilder::default()
        .pool_opts(pool_opts)
        .ip_or_hostname(env.doris_host.clone())
        .tcp_port(env.doris_port)
        .user(Some(env.doris_user.clone()))
        .prefer_socket(false);
    if !env.doris_pw.is_empty() {
        opts = opts.pass(Some(env.doris_pw.clone()));
    }
    Pool::new(opts)
}

fn oracle_connect(env: &SoakEnv) -> oracle::Connection {
    oracle::Connection::connect(&env.oracle_owner, &env.oracle_owner_pw, &env.oracle_dsn)
        .expect("connect to Oracle as DSE_IT owner")
}

/// Create N business + sequence-free CDC queue tables using the templates from
/// `dev/spikes/cdc-time-capture/templates/` (alternating U-only and B+U).
fn create_oracle_tables(env: &SoakEnv, tag: &str, count: usize) -> Vec<TableSpec> {
    let conn = oracle_connect(env);
    let mut specs = Vec::with_capacity(count);

    for i in 0..count {
        let kind = if i % 2 == 0 {
            TriggerKind::UOnly
        } else {
            TriggerKind::BPlusU
        };
        let biz = format!("DSE_IT_TCS_{tag}_T{i:02}");
        let cdc = format!("DSE_IT_TCS_{tag}_T{i:02}_Q");
        let trg = format!("TRG_TCS_{tag}_T{i:02}");
        let idx = format!("IDX_TCS_{tag}_T{i:02}");
        let doris_table = format!("soak_t{i:02}_raw_v");

        conn.execute(
            &format!(
                "CREATE TABLE {biz} (\
                    ORDER_ID   NUMBER(19)   PRIMARY KEY, \
                    LOT_ID     VARCHAR2(64) NOT NULL, \
                    STATUS     VARCHAR2(32) NOT NULL, \
                    QTY_CENTS  NUMBER(19)   NOT NULL, \
                    UPDATED_AT TIMESTAMP(6) NOT NULL\
                 )"
            ),
            &[],
        )
        .unwrap();

        // Sequence-free partitioned queue table (01_queue_table.sql template)
        conn.execute(
            &format!(
                "CREATE TABLE {cdc} (\
                    CDC_CREATED_AT TIMESTAMP(6) NOT NULL, \
                    OP_TYPE        CHAR(1)      NOT NULL, \
                    ORDER_ID       NUMBER(19)   NOT NULL, \
                    LOT_ID         VARCHAR2(64), \
                    STATUS         VARCHAR2(32), \
                    QTY_CENTS      NUMBER(19), \
                    UPDATED_AT     TIMESTAMP(6), \
                    CONSTRAINT CK_{cdc}_OP CHECK (OP_TYPE IN ('I', 'B', 'U', 'D'))\
                 ) PARTITION BY RANGE (CDC_CREATED_AT) \
                   INTERVAL (NUMTODSINTERVAL(1, 'DAY')) (\
                     PARTITION P_INIT VALUES LESS THAN (TIMESTAMP '2026-01-01 00:00:00')\
                 )"
            ),
            &[],
        )
        .unwrap();

        conn.execute(
            &format!("CREATE INDEX {idx} ON {cdc} (CDC_CREATED_AT) LOCAL"),
            &[],
        )
        .unwrap();

        let update_branch = match kind {
            TriggerKind::UOnly => format!(
                "INSERT INTO {cdc} (CDC_CREATED_AT, OP_TYPE, ORDER_ID, LOT_ID, STATUS, QTY_CENTS, UPDATED_AT) \
                 VALUES (v_ts, 'U', :NEW.ORDER_ID, :NEW.LOT_ID, :NEW.STATUS, :NEW.QTY_CENTS, :NEW.UPDATED_AT);"
            ),
            TriggerKind::BPlusU => format!(
                "IF :OLD.ORDER_ID <> :NEW.ORDER_ID THEN \
                   INSERT INTO {cdc} (CDC_CREATED_AT, OP_TYPE, ORDER_ID, LOT_ID, STATUS, QTY_CENTS, UPDATED_AT) \
                   VALUES (v_ts, 'B', :OLD.ORDER_ID, :OLD.LOT_ID, :OLD.STATUS, :OLD.QTY_CENTS, :OLD.UPDATED_AT); \
                 END IF; \
                 INSERT INTO {cdc} (CDC_CREATED_AT, OP_TYPE, ORDER_ID, LOT_ID, STATUS, QTY_CENTS, UPDATED_AT) \
                 VALUES (v_ts, 'U', :NEW.ORDER_ID, :NEW.LOT_ID, :NEW.STATUS, :NEW.QTY_CENTS, :NEW.UPDATED_AT);"
            ),
        };

        conn.execute(
            &format!(
                "CREATE OR REPLACE TRIGGER {trg} \
                 AFTER INSERT OR UPDATE OR DELETE ON {biz} \
                 FOR EACH ROW \
                 DECLARE \
                   v_ts TIMESTAMP(6) := SYSTIMESTAMP; \
                 BEGIN \
                   IF INSERTING THEN \
                     INSERT INTO {cdc} (CDC_CREATED_AT, OP_TYPE, ORDER_ID, LOT_ID, STATUS, QTY_CENTS, UPDATED_AT) \
                     VALUES (v_ts, 'I', :NEW.ORDER_ID, :NEW.LOT_ID, :NEW.STATUS, :NEW.QTY_CENTS, :NEW.UPDATED_AT); \
                   ELSIF UPDATING THEN \
                     {update_branch} \
                   ELSIF DELETING THEN \
                     INSERT INTO {cdc} (CDC_CREATED_AT, OP_TYPE, ORDER_ID, LOT_ID, STATUS, QTY_CENTS, UPDATED_AT) \
                     VALUES (v_ts, 'D', :OLD.ORDER_ID, :OLD.LOT_ID, :OLD.STATUS, :OLD.QTY_CENTS, :OLD.UPDATED_AT); \
                   END IF; \
                 END;"
            ),
            &[],
        )
        .unwrap();

        for t in [&biz, &cdc] {
            conn.execute(
                &format!("GRANT SELECT ON {t} TO {}", env.oracle_reader),
                &[],
            )
            .unwrap();
        }

        specs.push(TableSpec {
            biz_table: biz,
            cdc_table: cdc,
            doris_table,
            kind,
        });
    }

    specs
}

struct OracleCleanupGuard {
    env: SoakEnv,
    tables: Vec<String>,
}

impl Drop for OracleCleanupGuard {
    fn drop(&mut self) {
        if let Ok(conn) = oracle::Connection::connect(
            &self.env.oracle_owner,
            &self.env.oracle_owner_pw,
            &self.env.oracle_dsn,
        ) {
            for t in &self.tables {
                let _ = conn.execute(
                    &format!("DROP TABLE \"{t}\" CASCADE CONSTRAINTS PURGE"),
                    &[],
                );
            }
        }
    }
}

/// Chaos hooks invoked mid-run when opt-in flags are enabled.
struct ChaosHooks;

impl ChaosHooks {
    /// Kill and restart a worker child process (used once `tc-engine` spawns `dse-worker`).
    #[allow(dead_code)]
    async fn kill_and_restart_worker<F, Fut>(
        child: &mut tokio::process::Child,
        restart: F,
    ) -> tokio::process::Child
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = tokio::process::Child>,
    {
        let _ = child.kill().await;
        let _ = child.wait().await;
        restart().await
    }

    /// Simulate an Oracle session drop by closing a dedicated session cleanly and reconnecting.
    fn simulate_oracle_connection_drop(env: &SoakEnv) {
        let conn = oracle_connect(env);
        let _ = conn.close();
        let reconnected = oracle_connect(env);
        let one: i64 = reconnected
            .query_row_as("SELECT 1 FROM DUAL", &[])
            .expect("reconnected Oracle session healthy");
        assert_eq!(one, 1);
    }

    /// Briefly pause `doris-be` on `colima-qemu` and ALWAYS unpause it via RAII guard.
    async fn pause_doris_be(pause_secs: u64) {
        let secs = pause_secs.min(MAX_DORIS_PAUSE_SECS);
        struct UnpauseGuard;
        impl Drop for UnpauseGuard {
            fn drop(&mut self) {
                let _ = Command::new("docker")
                    .args(["--context", "colima-qemu", "unpause", "doris-be"])
                    .status();
            }
        }
        let status = Command::new("docker")
            .args(["--context", "colima-qemu", "pause", "doris-be"])
            .status()
            .expect("invoke docker pause doris-be");
        assert!(status.success(), "docker pause doris-be failed: {status}");
        let _guard = UnpauseGuard;
        tokio::time::sleep(Duration::from_secs(secs)).await;
    }
}

/// Run the concurrent Oracle workload (steady DML + rollbacks + bursts + long transactions).
async fn run_oracle_workload(
    env: &SoakEnv,
    cfg: &SoakConfig,
    specs: &[TableSpec],
) -> WorkloadStats {
    let stop = Arc::new(AtomicBool::new(false));
    let next_id = Arc::new(AtomicU64::new(1));

    // Worker 1 & 2: concurrent steady DML with rollbacks, PK changes, and periodic bursts
    let mut handles = Vec::new();
    let per_worker_rps = (cfg.rate_rps / 2).max(1);

    for worker_idx in 0..2u64 {
        let env = env.clone();
        let specs = specs.to_vec();
        let stop = Arc::clone(&stop);
        let next_id = Arc::clone(&next_id);
        let burst_rows = cfg.burst_rows;
        let seed = cfg.seed ^ (worker_idx.wrapping_add(1) * 0x9E37_79B9);

        handles.push(tokio::task::spawn_blocking(move || {
            let conn = oracle_connect(&env);
            let mut rng = Rng::new(seed);
            let mut live_ids: Vec<Vec<i64>> = vec![Vec::new(); specs.len()];
            let mut stats = WorkloadStats::default();
            let interval = Duration::from_secs_f64(1.0 / per_worker_rps as f64);
            let mut ops_since_burst = 0usize;

            while !stop.load(Ordering::Relaxed) {
                let tick = Instant::now();
                let do_burst = ops_since_burst >= 40;
                let batch_ops = if do_burst {
                    ops_since_burst = 0;
                    stats.bursts += 1;
                    burst_rows
                } else {
                    1
                };

                for _ in 0..batch_ops {
                    if stop.load(Ordering::Relaxed) {
                        break;
                    }
                    let t_idx = rng.range(specs.len() as u64) as usize;
                    let spec = &specs[t_idx];
                    let rollback = rng.range(10) == 0;
                    let action = rng.range(10);

                    if live_ids[t_idx].is_empty() || action < 5 {
                        // INSERT (bound)
                        let id = next_id.fetch_add(1, Ordering::Relaxed) as i64;
                        let lot = format!("LOT-{id:06}");
                        let status = "OPEN";
                        let qty = 1000 + (id % 500);
                        conn.execute(
                            &format!(
                                "INSERT INTO {} (ORDER_ID, LOT_ID, STATUS, QTY_CENTS, UPDATED_AT) \
                                 VALUES (:1, :2, :3, :4, SYSTIMESTAMP)",
                                spec.biz_table
                            ),
                            &[&id, &lot, &status, &qty],
                        )
                        .unwrap();
                        if rollback {
                            conn.rollback().unwrap();
                            stats.rollbacks += 1;
                        } else {
                            conn.commit().unwrap();
                            live_ids[t_idx].push(id);
                            stats.commits += 1;
                            stats.rows_inserted += 1;
                        }
                    } else if action < 8 {
                        // UPDATE (with PK change on B+U tables 40% of the time)
                        let pos = rng.range(live_ids[t_idx].len() as u64) as usize;
                        let old_id = live_ids[t_idx][pos];
                        let do_pk_change =
                            spec.kind == TriggerKind::BPlusU && rng.range(10) < 4;
                        let new_status = if rng.range(2) == 0 { "RUN" } else { "HOLD" };
                        let new_qty = 2000 + (rng.next_u64() % 900) as i64;

                        if do_pk_change {
                            let new_id = next_id.fetch_add(1, Ordering::Relaxed) as i64;
                            conn.execute(
                                &format!(
                                    "UPDATE {} SET ORDER_ID = :1, STATUS = :2, QTY_CENTS = :3, UPDATED_AT = SYSTIMESTAMP \
                                     WHERE ORDER_ID = :4",
                                    spec.biz_table
                                ),
                                &[&new_id, &new_status, &new_qty, &old_id],
                            )
                            .unwrap();
                            if rollback {
                                conn.rollback().unwrap();
                                stats.rollbacks += 1;
                            } else {
                                conn.commit().unwrap();
                                live_ids[t_idx][pos] = new_id;
                                stats.commits += 1;
                                stats.rows_updated += 1;
                                stats.pk_changes += 1;
                            }
                        } else {
                            conn.execute(
                                &format!(
                                    "UPDATE {} SET STATUS = :1, QTY_CENTS = :2, UPDATED_AT = SYSTIMESTAMP \
                                     WHERE ORDER_ID = :3",
                                    spec.biz_table
                                ),
                                &[&new_status, &new_qty, &old_id],
                            )
                            .unwrap();
                            if rollback {
                                conn.rollback().unwrap();
                                stats.rollbacks += 1;
                            } else {
                                conn.commit().unwrap();
                                stats.commits += 1;
                                stats.rows_updated += 1;
                            }
                        }
                    } else {
                        // DELETE (bound)
                        let pos = rng.range(live_ids[t_idx].len() as u64) as usize;
                        let id = live_ids[t_idx][pos];
                        conn.execute(
                            &format!("DELETE FROM {} WHERE ORDER_ID = :1", spec.biz_table),
                            &[&id],
                        )
                        .unwrap();
                        if rollback {
                            conn.rollback().unwrap();
                            stats.rollbacks += 1;
                        } else {
                            conn.commit().unwrap();
                            live_ids[t_idx].swap_remove(pos);
                            stats.commits += 1;
                            stats.rows_deleted += 1;
                        }
                    }
                    ops_since_burst += 1;
                }

                if let Some(rem) = interval.checked_sub(tick.elapsed()) {
                    std::thread::sleep(rem);
                }
            }
            stats
        }));
    }

    // Worker 3: long-transaction session (holds uncommitted row for `long_tx_duration`, then commits)
    {
        let env = env.clone();
        let spec = specs[0].clone();
        let stop = Arc::clone(&stop);
        let next_id = Arc::clone(&next_id);
        let hold = cfg.long_tx_duration;
        handles.push(tokio::task::spawn_blocking(move || {
            let conn = oracle_connect(&env);
            let mut stats = WorkloadStats::default();
            let mut round = 0u64;
            while !stop.load(Ordering::Relaxed) {
                let id = next_id.fetch_add(1, Ordering::Relaxed) as i64;
                let lot = format!("LONG-{id:06}");
                let status = "LONG_TX";
                let qty = 7777i64;
                conn.execute(
                    &format!(
                        "INSERT INTO {} (ORDER_ID, LOT_ID, STATUS, QTY_CENTS, UPDATED_AT) \
                         VALUES (:1, :2, :3, :4, SYSTIMESTAMP)",
                        spec.biz_table
                    ),
                    &[&id, &lot, &status, &qty],
                )
                .unwrap();

                let deadline = Instant::now() + hold;
                while Instant::now() < deadline && !stop.load(Ordering::Relaxed) {
                    std::thread::sleep(Duration::from_millis(100));
                }

                if round.is_multiple_of(2) {
                    conn.commit().unwrap();
                    stats.commits += 1;
                    stats.long_tx_commits += 1;
                    stats.rows_inserted += 1;
                } else {
                    conn.rollback().unwrap();
                    stats.rollbacks += 1;
                }
                round += 1;
            }
            stats
        }));
    }

    // Run for configured duration, triggering any enabled opt-in chaos hooks mid-run.
    let half = cfg.duration / 2;
    tokio::time::sleep(half).await;
    if cfg.chaos_drop_oracle {
        eprintln!("[tc-soak] chaos: simulating Oracle connection drop");
        let env_c = env.clone();
        tokio::task::spawn_blocking(move || ChaosHooks::simulate_oracle_connection_drop(&env_c))
            .await
            .unwrap();
    }
    if let Some(secs) = cfg.chaos_pause_doris_secs {
        eprintln!("[tc-soak] chaos: pausing doris-be for {secs}s");
        ChaosHooks::pause_doris_be(secs).await;
    }
    tokio::time::sleep(cfg.duration - half).await;

    stop.store(true, Ordering::Relaxed);

    let mut total = WorkloadStats::default();
    for h in handles {
        let s = h.await.unwrap();
        total.commits += s.commits;
        total.rollbacks += s.rollbacks;
        total.long_tx_commits += s.long_tx_commits;
        total.pk_changes += s.pk_changes;
        total.bursts += s.bursts;
        total.rows_inserted += s.rows_inserted;
        total.rows_updated += s.rows_updated;
        total.rows_deleted += s.rows_deleted;
    }
    total
}

/// Mirror Oracle committed business rows into Doris `raw_v` tables directly
/// (standalone verification mode before `tc-engine` lands).
async fn mirror_oracle_to_doris_standalone(
    env: &SoakEnv,
    pool: &Pool,
    doris_db: &str,
    specs: &[TableSpec],
) {
    let mut conn = pool.get_conn().await.unwrap();
    conn.query_drop(format!("CREATE DATABASE `{doris_db}`"))
        .await
        .unwrap();

    for spec in specs {
        conn.query_drop(format!(
            "CREATE TABLE `{doris_db}`.`{}` (\
                `ORDER_ID` BIGINT NOT NULL, \
                `LOT_ID` VARCHAR(64) NOT NULL, \
                `STATUS` VARCHAR(32) NOT NULL, \
                `QTY_CENTS` BIGINT NOT NULL\
             ) UNIQUE KEY (`ORDER_ID`) DISTRIBUTED BY HASH (`ORDER_ID`) BUCKETS 1 \
             PROPERTIES (\"replication_num\" = \"1\")",
            spec.doris_table
        ))
        .await
        .unwrap();

        let env_c = env.clone();
        let biz = spec.biz_table.clone();
        let rows: Vec<(i64, String, String, i64)> = tokio::task::spawn_blocking(move || {
            let oconn = oracle_connect(&env_c);
            let mut out = Vec::new();
            for r in oconn
                .query(
                    &format!(
                        "SELECT ORDER_ID, LOT_ID, STATUS, QTY_CENTS FROM {biz} ORDER BY ORDER_ID"
                    ),
                    &[],
                )
                .unwrap()
            {
                let r = r.unwrap();
                out.push((
                    r.get(0).unwrap(),
                    r.get(1).unwrap(),
                    r.get(2).unwrap(),
                    r.get(3).unwrap(),
                ));
            }
            out
        })
        .await
        .unwrap();

        for chunk in rows.chunks(200) {
            let vals: Vec<String> = chunk
                .iter()
                .map(|(id, lot, st, qty)| format!("({id}, '{lot}', '{st}', {qty})"))
                .collect();
            conn.query_drop(format!(
                "INSERT INTO `{doris_db}`.`{}` VALUES {}",
                spec.doris_table,
                vals.join(", ")
            ))
            .await
            .unwrap();
        }
    }
}

fn doris_i64_at(row: &Row, i: usize) -> i64 {
    match row.as_ref(i) {
        Some(Value::Int(v)) => *v,
        Some(Value::UInt(v)) => i64::try_from(*v).unwrap(),
        Some(Value::Bytes(b)) => String::from_utf8_lossy(b).trim().parse().unwrap(),
        other => panic!("unexpected Doris i64 column {i}: {other:?}"),
    }
}

fn doris_str_at(row: &Row, i: usize) -> String {
    match row.as_ref(i) {
        Some(Value::Bytes(b)) => String::from_utf8_lossy(b).into_owned(),
        other => panic!("unexpected Doris string column {i}: {other:?}"),
    }
}

/// Chunked, bounded key-set + per-row hash verifier comparing Oracle business table
/// against Doris `raw_v` in chunks of `VERIFY_CHUNK_KEYS` keys.
async fn verify_table_chunked(
    env: &SoakEnv,
    pool: &Pool,
    doris_db: &str,
    spec: &TableSpec,
) -> TableDiff {
    let env_c = env.clone();
    let biz = spec.biz_table.clone();
    let (ora_min, ora_max): (Option<i64>, Option<i64>) = tokio::task::spawn_blocking(move || {
        let conn = oracle_connect(&env_c);
        conn.query_row_as(
            &format!("SELECT MIN(ORDER_ID), MAX(ORDER_ID) FROM {biz}"),
            &[],
        )
        .unwrap()
    })
    .await
    .unwrap();

    let mut dconn = pool.get_conn().await.unwrap();
    let dbounds: Vec<Row> = dconn
        .query(format!(
            "SELECT MIN(`ORDER_ID`), MAX(`ORDER_ID`) FROM `{doris_db}`.`{}`",
            spec.doris_table
        ))
        .await
        .unwrap();
    let (dor_min, dor_max) = if let Some(r) = dbounds.first() {
        let min_v = match r.as_ref(0) {
            Some(Value::NULL) | None => None,
            _ => Some(doris_i64_at(r, 0)),
        };
        let max_v = match r.as_ref(1) {
            Some(Value::NULL) | None => None,
            _ => Some(doris_i64_at(r, 1)),
        };
        (min_v, max_v)
    } else {
        (None, None)
    };

    let mut diff = TableDiff {
        table: spec.biz_table.clone(),
        ..TableDiff::default()
    };

    let (Some(lo_all), Some(hi_all)) = (
        match (ora_min, dor_min) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        },
        match (ora_max, dor_max) {
            (Some(a), Some(b)) => Some(a.max(b)),
            (a, b) => a.or(b),
        },
    ) else {
        return diff;
    };

    let mut cur = lo_all;
    while cur <= hi_all {
        let end = cur.saturating_add(VERIFY_CHUNK_KEYS);
        diff.chunks_scanned += 1;

        // Oracle bounded chunk (bound variables :1, :2)
        let env_c = env.clone();
        let biz = spec.biz_table.clone();
        let ora_map: BTreeMap<i64, u64> = tokio::task::spawn_blocking(move || {
            let conn = oracle_connect(&env_c);
            let mut m = BTreeMap::new();
            for r in conn
                .query(
                    &format!(
                        "SELECT ORDER_ID, LOT_ID, STATUS, QTY_CENTS FROM {biz} \
                         WHERE ORDER_ID >= :1 AND ORDER_ID < :2"
                    ),
                    &[&cur, &end],
                )
                .unwrap()
            {
                let r = r.unwrap();
                let id: i64 = r.get(0).unwrap();
                let lot: String = r.get(1).unwrap();
                let st: String = r.get(2).unwrap();
                let qty: i64 = r.get(3).unwrap();
                m.insert(id, fnv1a_row_hash(id, &lot, &st, qty));
            }
            m
        })
        .await
        .unwrap();

        // Doris bounded chunk
        let drows: Vec<Row> = dconn
            .query(format!(
                "SELECT `ORDER_ID`, `LOT_ID`, `STATUS`, `QTY_CENTS` \
                 FROM `{doris_db}`.`{}` \
                 WHERE `ORDER_ID` >= {cur} AND `ORDER_ID` < {end}",
                spec.doris_table
            ))
            .await
            .unwrap();
        let mut dor_map: BTreeMap<i64, u64> = BTreeMap::new();
        for r in &drows {
            let id = doris_i64_at(r, 0);
            let lot = doris_str_at(r, 1);
            let st = doris_str_at(r, 2);
            let qty = doris_i64_at(r, 3);
            dor_map.insert(id, fnv1a_row_hash(id, &lot, &st, qty));
        }

        diff.oracle_rows += ora_map.len();
        diff.doris_rows += dor_map.len();

        let all_keys: BTreeSet<i64> = ora_map.keys().chain(dor_map.keys()).copied().collect();
        for k in all_keys {
            match (ora_map.get(&k), dor_map.get(&k)) {
                (Some(_), None) => diff.missing_in_doris.push(k),
                (None, Some(_)) => diff.extra_in_doris.push(k),
                (Some(&oh), Some(&dh)) if oh != dh => diff.hash_mismatches.push((k, oh, dh)),
                _ => {}
            }
        }
        cur = end;
    }

    diff
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tc_soak_driver_and_verifier() {
    let Some(env) = load_env() else { return };
    let cfg = load_config();
    let tag = rand_tag();
    let doris_db = format!("dse_it_tc_soak_{}", tag.to_ascii_lowercase());

    let specs = create_oracle_tables(&env, &tag, cfg.tables);
    let _oracle_guard = OracleCleanupGuard {
        env: env.clone(),
        tables: specs
            .iter()
            .flat_map(|s| [s.biz_table.clone(), s.cdc_table.clone()])
            .collect(),
    };

    // TODO(tc-engine): When `tc-engine` lands, replace the standalone mirror below with:
    //   1. Start `dse-server` and `dse-worker` configured with:
    //        cdc_mode: "time"
    //        settle_window_secs: 120
    //        bucket_secs: 60
    //        tables: each `spec.biz_table` -> `spec.cdc_table` (U-only and B+U)
    //   2. If `cfg.chaos_kill_worker`, call `ChaosHooks::kill_and_restart_worker` mid-run.
    //   3. After `run_oracle_workload` finishes, poll `/metrics` until
    //      `dse_table_lag_seconds == 0` and all settle buckets are settled (with deadline).
    let stats = run_oracle_workload(&env, &cfg, &specs).await;
    eprintln!(
        "[tc-soak] workload complete: tables={} commits={} rollbacks={} long_tx_commits={} pk_changes={} bursts={} ins={} upd={} del={}",
        specs.len(),
        stats.commits,
        stats.rollbacks,
        stats.long_tx_commits,
        stats.pk_changes,
        stats.bursts,
        stats.rows_inserted,
        stats.rows_updated,
        stats.rows_deleted
    );
    assert!(stats.commits > 0, "workload must commit rows");
    assert!(
        stats.long_tx_commits > 0,
        "workload must exercise long tx commits"
    );

    // Verify no-sequence CDC queue tables captured events (and B+U emitted B on PK change).
    let env_c = env.clone();
    let specs_c = specs.clone();
    let queue_counts: Vec<(String, i64, i64)> = tokio::task::spawn_blocking(move || {
        let conn = oracle_connect(&env_c);
        specs_c
            .iter()
            .map(|s| {
                let total: i64 = conn
                    .query_row_as(&format!("SELECT COUNT(*) FROM {}", s.cdc_table), &[])
                    .unwrap();
                let b_rows: i64 = conn
                    .query_row_as(
                        &format!("SELECT COUNT(*) FROM {} WHERE OP_TYPE = 'B'", s.cdc_table),
                        &[],
                    )
                    .unwrap();
                (s.cdc_table.clone(), total, b_rows)
            })
            .collect()
    })
    .await
    .unwrap();
    for (q, total, b_rows) in &queue_counts {
        eprintln!("[tc-soak] queue {q}: total_rows={total} b_rows={b_rows}");
        assert!(*total > 0, "queue {q} must have captured CDC rows");
    }

    let pool = doris_pool(&env);
    let run_verify = async {
        if cfg.standalone {
            mirror_oracle_to_doris_standalone(&env, &pool, &doris_db, &specs).await;
        }
        for spec in &specs {
            let diff = verify_table_chunked(&env, &pool, &doris_db, spec).await;
            eprintln!(
                "[tc-soak] verify {}: ora={} dor={} chunks={} clean={}",
                diff.table,
                diff.oracle_rows,
                diff.doris_rows,
                diff.chunks_scanned,
                diff.is_clean()
            );
            assert!(diff.is_clean(), "verifier found unexpected diff: {diff:?}");
        }

        // Negative self-check in standalone mode: mutate 1 row in Doris and assert the
        // chunked verifier catches the exact key hash mismatch.
        if cfg.standalone && !specs.is_empty() {
            let mut dconn = pool.get_conn().await.unwrap();
            let first_row: Option<Row> = dconn
                .query_first(format!(
                    "SELECT `ORDER_ID` FROM `{doris_db}`.`{}` LIMIT 1",
                    specs[0].doris_table
                ))
                .await
                .unwrap();
            if let Some(r) = first_row {
                let target_id = doris_i64_at(&r, 0);
                dconn
                    .query_drop(format!(
                        "UPDATE `{doris_db}`.`{}` SET `STATUS` = 'CORRUPTED' WHERE `ORDER_ID` = {target_id}",
                        specs[0].doris_table
                    ))
                    .await
                    .unwrap();
                let diff = verify_table_chunked(&env, &pool, &doris_db, &specs[0]).await;
                assert_eq!(
                    diff.hash_mismatches.len(),
                    1,
                    "verifier must detect injected mismatch on ORDER_ID={target_id}: {diff:?}"
                );
                assert_eq!(diff.hash_mismatches[0].0, target_id);
            }
        }
    };

    run_verify.await;

    let mut dconn = pool.get_conn().await.unwrap();
    let _ = dconn
        .query_drop(format!("DROP DATABASE IF EXISTS `{doris_db}` FORCE"))
        .await;
    drop(dconn);
    pool.disconnect().await.unwrap();
}

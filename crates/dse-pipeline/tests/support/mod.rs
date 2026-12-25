//! Fake (FakeOracle + FakeDoris) harness shared by the pipeline tests.
//!
//! A [`Cluster`] is what workers share: the coordination stores (leases, checkpoints,
//! concurrency slots, control records), the Doris sink and the Oracle sources. Each
//! [`Cluster::worker`] builds its own `PipelineContext` on top of them, so two workers share
//! nothing in memory but those.
#![allow(dead_code)]

use async_trait::async_trait;
use dse_coord_local::{Clock, Local};
use dse_core::meta_columns::MetaColumnNames;
use dse_core::traits::{
    ConcurrencyLimiter, ConfigStore, LeaseStore, RuntimeInspector, SecretProvider, StateStore,
};
use dse_core::{Error, Result};
use dse_engine::testkit::{lot_key, lot_row, lot_schema};
use dse_engine::{CdcStepOutcome, FakeDoris, FakeOracle, ManualClock, MemoryNotifier, Row, RowKey};
use dse_pipeline::{
    CdcHandle, Hooks, MemoryNamesStore, PipelineContext, PipelineSettings, SinkAdmin, Sinks,
    Stores, SyncMode, TableEntry,
};
use dse_sink_doris::apply::TableBinding;
use dse_sink_doris::ddl::TableDdl;
use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};
use std::time::Duration;

pub const T: &str = "lot_hist";

pub struct NoSecrets;
#[async_trait]
impl SecretProvider for NoSecrets {
    async fn resolve(&self, _: &str) -> Result<String> {
        Err(Error::NotFound)
    }
}

/// FakeDoris cannot rename columns: record the request and return the renamed DDL.
///
/// With `expiry` set, plans and executes the automatic expiry of an expired `Shadow` backup
/// on that FakeDoris (archives are not modelled).
#[derive(Default)]
pub struct FakeAdmin {
    pub renames: Mutex<Vec<MetaColumnNames>>,
    pub expiry: Mutex<Option<Arc<FakeDoris>>>,
    pub expiry_plans: std::sync::atomic::AtomicUsize,
    pub expired: Mutex<Vec<String>>,
}
#[async_trait]
impl SinkAdmin for FakeAdmin {
    fn bind(&self, _: &TableDdl) -> Result<()> {
        Ok(())
    }
    async fn plan_backup_expiry(
        &self,
        table: &str,
        max_drops: usize,
    ) -> Result<dse_sink_doris::swap::BackupRotation> {
        use dse_engine::SwapTarget;
        self.expiry_plans
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let doris = self.expiry.lock().unwrap().clone();
        let mut plan = dse_sink_doris::swap::BackupRotation {
            table: table.into(),
            ..Default::default()
        };
        let Some(doris) = doris else {
            return Ok(plan);
        };
        let now = u64::try_from(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis(),
        )
        .unwrap();
        if let Some(m) = doris.shadow_marker(table).await?
            && m.retention.retain_until_ms <= now
            && max_drops > 0
        {
            plan.drops.push(dse_sink_doris::swap::BackupDrop {
                table: table.into(),
                archive: format!("{table}__shadow"),
                expiry_ms: m.retention.retain_until_ms,
                reason: "shadow retention expired (automatic expiry)".into(),
            });
        }
        Ok(plan)
    }
    async fn execute_backup_rotation(
        &self,
        plan: &dse_sink_doris::swap::BackupRotation,
    ) -> Result<Vec<dse_sink_doris::swap::BackupDrop>> {
        use dse_engine::SwapTarget;
        let doris = self.expiry.lock().unwrap().clone();
        let Some(doris) = doris else {
            return Ok(Vec::new());
        };
        for d in &plan.drops {
            doris.drop_shadow(&d.table).await?;
            self.expired.lock().unwrap().push(d.archive.clone());
        }
        Ok(plan.drops.clone())
    }
    async fn rename_meta_columns(
        &self,
        ddl: &TableDdl,
        next: &MetaColumnNames,
    ) -> Result<(TableDdl, String)> {
        self.renames.lock().unwrap().push(next.clone());
        let mut schema = (*ddl.binding.schema).clone();
        schema.meta = next.clone();
        let mut out = ddl.clone();
        out.binding.schema = Arc::new(schema);
        Ok((out, "renamed (fake)".into()))
    }
}

/// Coordination backends of a cluster.
#[derive(Clone)]
pub struct CoordStores {
    pub leases: Arc<dyn LeaseStore>,
    pub state: Arc<dyn StateStore>,
    pub limiter: Arc<dyn ConcurrencyLimiter>,
    pub config: Arc<dyn ConfigStore>,
    /// Shared work queue view (to prove backlog splits never land there).
    pub inspector: Option<Arc<dyn RuntimeInspector>>,
}

impl CoordStores {
    pub fn local(clock: Arc<dyn Clock>) -> Self {
        let l = Arc::new(Local::new(clock));
        Self {
            leases: l.clone(),
            state: l.clone(),
            limiter: l.clone(),
            config: l.clone(),
            inspector: Some(l),
        }
    }
}

/// What every worker of a test cluster shares.
pub struct Cluster {
    pub clock: Arc<dyn Clock>,
    pub stores: CoordStores,
    pub doris: Arc<FakeDoris>,
    pub sources: Vec<Arc<FakeOracle>>,
    pub admin: Arc<FakeAdmin>,
    pub names: Arc<MemoryNamesStore>,
    pub settings: PipelineSettings,
}

/// Settings for fast deterministic tests.
pub fn fast_settings() -> PipelineSettings {
    PipelineSettings {
        poll_interval: Duration::from_millis(5),
        max_wait: Duration::ZERO,
        checkpoint_interval: Duration::ZERO,
        drain_timeout: Duration::from_secs(5),
        target_splits: 3,
        control_poll: Duration::ZERO,
        op_timeout: Duration::from_secs(30),
        catchup_timeout: Duration::from_secs(30),
        ..PipelineSettings::default()
    }
}

impl Cluster {
    pub fn new(clock: Arc<dyn Clock>, stores: CoordStores, sources: Vec<Arc<FakeOracle>>) -> Self {
        Self {
            clock,
            stores,
            doris: FakeDoris::new(),
            sources,
            admin: Arc::default(),
            names: Arc::default(),
            settings: fast_settings(),
        }
    }

    /// A worker: its own context over the shared stores, sink and sources, with the table
    /// registered as bootstrap would (first source, default names).
    pub fn worker(&self, id: &str) -> PipelineContext {
        let sinks = Sinks {
            log: self.doris.clone(),
            applier: self.doris.clone(),
            writer: self.doris.clone(),
            swap: self.doris.clone(),
            admin: self.admin.clone(),
        };
        let ctx = PipelineContext::new(
            id,
            Stores {
                leases: Arc::clone(&self.stores.leases),
                state: Arc::clone(&self.stores.state),
                limiter: Arc::clone(&self.stores.limiter),
            },
            Arc::new(MemoryNotifier::new()),
            Arc::clone(&self.clock),
            Arc::new(NoSecrets),
            sinks,
            self.settings.clone(),
        )
        .with_config_store(Arc::clone(&self.stores.config))
        .with_hooks(Hooks {
            names: self.names.clone(),
            ..Hooks::default()
        });
        for s in &self.sources {
            ctx.add_source(s.clone()).unwrap();
        }
        ctx.put_table(TableEntry {
            ddl: TableDdl::new(TableBinding::new(lot_schema(T), "log", "raw"), "raw_v"),
            source: self.sources[0].source_name_owned(),
            mode: SyncMode::Cdc,
            cdc_tables: HashMap::new(),
            meta_version: Some(1),
            epoch_start_serial: None,
            max_wait_ms: None,
            hole_suspect_after: None,
            tuning: Default::default(),
            cdc_capture: Default::default(),
            accept_dst_fallback_risk: false,
            accept_late_commit_risk: false,
            watermark_indexed: None,
        })
        .unwrap();
        ctx
    }

    pub fn raw_v(&self) -> BTreeMap<RowKey, Row> {
        self.doris
            .raw_v(T)
            .into_iter()
            .map(|(k, r)| (k, r.row))
            .collect()
    }
}

pub trait SourceName {
    fn source_name_owned(&self) -> String;
}
impl SourceName for FakeOracle {
    fn source_name_owned(&self) -> String {
        dse_engine::EngineSource::source_name(self).to_string()
    }
}

/// Step until idle.
pub async fn drain(h: &CdcHandle) {
    for _ in 0..500 {
        if h.step().await.unwrap() == CdcStepOutcome::Idle {
            return;
        }
    }
    panic!("stream did not go idle");
}

/// Step until every change committed before the call is in `log`: old holes are re-read
/// less often (by age), so a manual clock is ticked 1 s per step until a step is `Idle` and
/// the coverage point passes the start.
pub async fn drain_covered(h: &CdcHandle, m: &Mirror) {
    let start = i64::try_from(m.now_ms()).unwrap();
    for _ in 0..5_000 {
        m.tick(Duration::from_secs(1));
        let idle = h.step().await.unwrap() == CdcStepOutcome::Idle;
        let covered = h
            .lock()
            .await
            .as_ref()
            .and_then(|j| j.coverage_ms())
            .is_some_and(|c| c > start);
        if idle && covered {
            return;
        }
    }
    panic!("stream never covered the changes before the drain");
}

/// Two independent sources fed the same changes (each assigns its own `SERIAL_ID` and
/// `CDC_CREATED_AT` at insert time, like two databases written by the same application).
pub struct Mirror {
    pub a: Arc<FakeOracle>,
    pub b: Arc<FakeOracle>,
    clock: Arc<dyn Clock>,
    manual: Option<Arc<ManualClock>>,
    version: Mutex<u64>,
}

/// A transaction open on both sources.
pub struct MirrorTx {
    pub a: u64,
    pub b: u64,
}

impl Mirror {
    /// On a manual clock starting at `start_ms` ([`Self::tick`] moves it).
    pub fn new(start_ms: u64) -> Self {
        let manual = Arc::new(ManualClock::new(start_ms));
        Self::build(manual.clone(), Some(manual))
    }

    /// On the given (real) clock; [`Self::tick`] does nothing.
    pub fn on(clock: Arc<dyn Clock>) -> Self {
        Self::build(clock, None)
    }

    fn build(clock: Arc<dyn Clock>, manual: Option<Arc<ManualClock>>) -> Self {
        let a = FakeOracle::with_start_serial("MFGA", clock.clone(), 1);
        let b = FakeOracle::with_start_serial("MFGB", clock.clone(), 70_001);
        a.create_table(lot_schema(T));
        b.create_table(lot_schema(T));
        Self {
            a,
            b,
            clock,
            manual,
            version: Mutex::new(1),
        }
    }

    pub fn clock(&self) -> Arc<dyn Clock> {
        Arc::clone(&self.clock)
    }

    pub fn now_ms(&self) -> u64 {
        u64::try_from(self.clock.now().as_millis()).unwrap()
    }

    pub fn tick(&self, d: Duration) {
        if let Some(m) = &self.manual {
            m.advance(d);
        }
    }

    fn row(&self, uk: &str, value: i64) -> Row {
        let mut v = self.version.lock().unwrap();
        *v += 1;
        lot_row(uk, value, i64::try_from(self.now_ms()).unwrap(), *v)
    }

    pub fn begin(&self) -> MirrorTx {
        MirrorTx {
            a: self.a.begin_tx(T),
            b: self.b.begin_tx(T),
        }
    }

    pub fn tx_insert(&self, tx: &MirrorTx, uk: &str, value: i64) {
        let r = self.row(uk, value);
        self.a.tx_insert_row(tx.a, r.clone()).unwrap();
        self.b.tx_insert_row(tx.b, r).unwrap();
    }

    pub fn tx_update(&self, tx: &MirrorTx, uk: &str, new_uk: &str, value: i64) {
        let r = self.row(new_uk, value);
        self.a.tx_update_row(tx.a, &lot_key(uk), r.clone()).unwrap();
        self.b.tx_update_row(tx.b, &lot_key(uk), r).unwrap();
    }

    pub fn tx_delete(&self, tx: &MirrorTx, uk: &str) {
        self.a.tx_delete_row(tx.a, &lot_key(uk)).unwrap();
        self.b.tx_delete_row(tx.b, &lot_key(uk)).unwrap();
    }

    pub fn commit(&self, tx: MirrorTx) {
        self.a.commit_tx(tx.a).unwrap();
        self.b.commit_tx(tx.b).unwrap();
    }

    pub fn insert(&self, uk: &str, value: i64) {
        let tx = self.begin();
        self.tx_insert(&tx, uk, value);
        self.commit(tx);
    }

    pub fn update(&self, uk: &str, new_uk: &str, value: i64) {
        let tx = self.begin();
        self.tx_update(&tx, uk, new_uk, value);
        self.commit(tx);
    }

    pub fn delete(&self, uk: &str) {
        let tx = self.begin();
        self.tx_delete(&tx, uk);
        self.commit(tx);
    }
}

/// Keys of `want` and `got` that differ (missing, stale or different), by `uk`.
pub fn diff(want: &BTreeMap<RowKey, Row>, got: &BTreeMap<RowKey, Row>) -> Vec<String> {
    let uk = |k: &RowKey| match &k[0] {
        dse_engine::Datum::Str(s) => s.clone(),
        other => format!("{other:?}"),
    };
    let mut out: Vec<String> = want
        .iter()
        .filter(|(k, v)| got.get(*k) != Some(*v))
        .map(|(k, _)| uk(k))
        .chain(got.keys().filter(|k| !want.contains_key(*k)).map(uk))
        .collect();
    out.sort();
    out.dedup();
    out
}

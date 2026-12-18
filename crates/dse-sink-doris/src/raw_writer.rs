//! `RawWriter` on Stream Load: snapshot and batch rows straight into `raw` or its shadow.
//!
//! The batch already carries every raw column the engine stamps (source values plus the
//! `RAW_META` columns, including `seq`), named through the table's `MetaColumnNames`; it is
//! encoded as flat JSON lines in the payload contract of [`crate::log_sink`] and loaded with a
//! two-phase Stream Load (fresh label per attempt). The merge-on-write sequence column decides
//! against rows already present, so a rerun with the same `seq` is idempotent. Columns the
//! batch does not carry (`ingested_at`, `written_at`) take their defaults.
use crate::{
    Doris,
    apply::Bindings,
    log_sink::{encode_flat, load_2pc},
};
use async_trait::async_trait;
use dse_core::{Error, Result};
use dse_engine::traits::{RawWriteBatch, RawWriter};

/// [`RawWriter`] on a real Doris cluster.
pub struct DorisRawWriter {
    doris: Doris,
    bindings: Bindings,
}

impl DorisRawWriter {
    pub fn new(doris: Doris, bindings: Bindings) -> Self {
        Self { doris, bindings }
    }
}

#[async_trait]
impl RawWriter for DorisRawWriter {
    async fn write_raw(&self, batch: &RawWriteBatch) -> Result<u64> {
        let b = self.bindings.get(&batch.table)?;
        if batch.data.schema().fields() != batch.schema.raw_arrow_schema().fields() {
            return Err(Error::InvalidInput(format!(
                "raw batch layout does not match table {}",
                batch.table
            )));
        }
        if batch.num_rows() == 0 {
            return Ok(0);
        }
        let table = b.target_table(batch.target);
        // The batch id only feeds the label; raw writes have none, so use the row count.
        load_2pc(
            &self.doris,
            &b.raw_db,
            &table,
            batch.num_rows() as u64,
            encode_flat(&batch.data)?,
        )
        .await?;
        Ok(batch.num_rows() as u64)
    }
}

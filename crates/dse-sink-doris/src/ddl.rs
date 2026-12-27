//! DDL for the `log`, `raw` and `raw_v` objects of one synced table (docs/schema.md 2–3).
//!
//! * `log`: DUPLICATE KEY (`cdc_date`, `serial_id`), daily partitions on the `cdc_date` column
//!   (UTC dates) created on load by `AUTO PARTITION BY RANGE (date_trunc(cdc_date, 'day'))`,
//!   source row in the `json_payload` VARIANT column. No dynamic partition window: a row is
//!   never rejected for its date (CDC that fell behind after an outage, or a Replay of old
//!   Oracle CDC rows, still loads). Retention belongs to the purge job (dse-purge-doris,
//!   drop/truncate of partitions below a cutoff); do not enable `dynamic_partition` on log.
//! * `raw`: merge-on-write UNIQUE KEY on the composite unique key (key columns first, in key
//!   order), `function_column.sequence_col` = the `seq` column. With a per-table
//!   [`RawPartition`] (a DATE/DATETIME unique key column) it is created with
//!   `AUTO PARTITION BY RANGE (date_trunc(<column>, 'day'|'month'))` so raw retention can drop
//!   partitions; the shadow (`CREATE TABLE ... LIKE`) keeps it. An existing raw table is never
//!   altered: when its partitioning differs from the configured one, `ensure` reports it and
//!   the next DataInit creates the shadow from [`TableDdl::shadow_sql`] instead of `LIKE`.
//! * `raw_v`: the source columns of `raw` where `is_deleted = 0`.
//!
//! Every metadata column is named through the table's `MetaColumnNames` and carries
//! `COMMENT 'dse:meta=<logical key>'`. Source column types default to the Arrow mapping in
//! [`crate::apply::doris_type`]; pass the Oracle-derived Doris types
//! (`SourceColumn::doris_type` in dse-source-oracle, e.g. `VARCHAR(192)` for `VARCHAR2(64)`)
//! with [`TableDdl::with_source_type`] so the raw table matches the source mapping.
//!
//! [`TableDdl::ensure`] is idempotent and never alters an existing object: it creates what is
//! missing and compares what exists with the expected layout, returning the differences.
use crate::{
    Doris,
    apply::{TableBinding, doris_type},
    sql::{identifier, qualified},
};
use dse_core::sql_literal::property_literal;
use dse_core::{Error, RawPartition, Result, meta_columns::MetaColumn};
use dse_engine::RawTarget;
use mysql_async::prelude::Queryable;
use std::collections::BTreeMap;

fn err(e: impl std::fmt::Display) -> Error {
    Error::Backend(e.to_string())
}

fn literal(s: &str) -> String {
    format!("'{}'", s.replace('\\', "\\\\").replace('\'', "''"))
}

/// `\nPROPERTIES (...)`, or nothing when there are none.
fn properties(props: &[(String, String)]) -> String {
    if props.is_empty() {
        return String::new();
    }
    format!(
        "\nPROPERTIES (\n{}\n)",
        props
            .iter()
            .map(|(k, v)| format!("    {} = {}", property_literal(k), property_literal(v)))
            .collect::<Vec<_>>()
            .join(",\n")
    )
}

/// Physical options that are not part of the logical layout.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DdlOptions {
    /// `None` = `BUCKETS AUTO`.
    pub buckets: Option<u32>,
    /// `None` = cluster default replication.
    pub replication_num: Option<u16>,
}

/// Largest explicit `BUCKETS` count accepted from configuration.
pub const MAX_BUCKETS: u32 = 1024;

/// Bucket count policy for new log/raw tables: a global default plus per-table overrides.
///
/// `None` means `BUCKETS AUTO` (production default). Single-BE dev/test setups set `1`
/// explicitly (`DSE_DORIS_BUCKETS=1`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct BucketPolicy {
    default: Option<u32>,
    per_table: BTreeMap<String, Option<u32>>,
}

impl BucketPolicy {
    /// Parse `"auto"` or a count in `1..=MAX_BUCKETS`.
    pub fn parse_buckets(raw: &str) -> Result<Option<u32>> {
        let t = raw.trim();
        if t.eq_ignore_ascii_case("auto") {
            return Ok(None);
        }
        match t.parse::<u32>() {
            Ok(n) if (1..=MAX_BUCKETS).contains(&n) => Ok(Some(n)),
            _ => Err(Error::InvalidInput(format!(
                "invalid buckets '{raw}': expected 'auto' or 1..={MAX_BUCKETS}"
            ))),
        }
    }

    /// `default`: `"auto"`/count (absent = AUTO). `overrides`: `table=auto|N` pairs, comma separated.
    pub fn parse(default: Option<&str>, overrides: Option<&str>) -> Result<Self> {
        let default = match default.map(str::trim).filter(|s| !s.is_empty()) {
            Some(d) => Self::parse_buckets(d)?,
            None => None,
        };
        let mut per_table = BTreeMap::new();
        for pair in overrides.unwrap_or("").split(',') {
            let pair = pair.trim();
            if pair.is_empty() {
                continue;
            }
            let (table, n) = pair.split_once('=').ok_or_else(|| {
                Error::InvalidInput(format!("invalid table buckets '{pair}': expected table=N"))
            })?;
            let table = table.trim();
            if table.is_empty() {
                return Err(Error::InvalidInput(format!(
                    "invalid table buckets '{pair}': empty table name"
                )));
            }
            per_table.insert(table.to_string(), Self::parse_buckets(n)?);
        }
        Ok(Self { default, per_table })
    }

    /// Physical options for `table`.
    pub fn options_for(&self, table: &str, replication_num: Option<u16>) -> DdlOptions {
        DdlOptions {
            buckets: self.per_table.get(table).copied().unwrap_or(self.default),
            replication_num,
        }
    }
}

/// One expected column.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExpectedColumn {
    pub name: String,
    pub sql_type: String,
    pub nullable: bool,
    pub default: Option<String>,
    /// `Some(dse:meta=<key>)` for metadata columns.
    pub comment: Option<String>,
}

impl ExpectedColumn {
    pub(crate) fn definition(&self) -> Result<String> {
        let mut d = format!(
            "{} {} {}",
            identifier(&self.name)?,
            self.sql_type,
            if self.nullable { "NULL" } else { "NOT NULL" }
        );
        if let Some(v) = &self.default {
            d.push_str(&format!(" DEFAULT {v}"));
        }
        if let Some(c) = &self.comment {
            d.push_str(&format!(" COMMENT {}", literal(c)));
        }
        Ok(d)
    }
}

/// One difference between an existing object and the expected layout.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LayoutDiff {
    /// `db.table` of the object.
    pub object: String,
    /// Column name, or `None` for a table-level property.
    pub column: Option<String>,
    pub what: String,
    pub expected: String,
    pub actual: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ObjectState {
    Created,
    Existing,
}

/// Outcome of [`TableDdl::ensure`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DdlReport {
    pub log: ObjectState,
    pub raw: ObjectState,
    pub raw_v: ObjectState,
    pub diffs: Vec<LayoutDiff>,
}

impl DdlReport {
    pub fn is_clean(&self) -> bool {
        self.diffs.is_empty()
    }
}

/// DDL generator for one table binding.
#[derive(Debug, Clone)]
pub struct TableDdl {
    pub binding: TableBinding,
    pub raw_v_db: String,
    pub source_types: BTreeMap<String, String>,
    pub options: DdlOptions,
    /// Per-table raw partitioning (`None`: unpartitioned raw).
    pub raw_partition: Option<RawPartition>,
}

const RAW_META_LAYOUT: [(MetaColumn, &str, bool, Option<&str>); 18] = [
    (MetaColumn::SerialId, "BIGINT", true, None),
    (MetaColumn::Op, "CHAR(1)", true, None),
    (MetaColumn::CdcCreatedAt, "DATETIME(6)", true, None),
    (MetaColumn::Src, "VARCHAR(16)", false, None),
    (MetaColumn::Epoch, "INT", false, None),
    (MetaColumn::LogId, "BIGINT", true, None),
    (MetaColumn::BatchId, "BIGINT", true, None),
    (MetaColumn::IngestedAt, "DATETIME(6)", true, None),
    (MetaColumn::Seq, "LARGEINT", false, None),
    (MetaColumn::Mode, "VARCHAR(16)", false, None),
    (MetaColumn::JobId, "BIGINT", false, None),
    (MetaColumn::SplitId, "BIGINT", true, None),
    (MetaColumn::Worker, "VARCHAR(64)", false, None),
    (MetaColumn::ExtractedAt, "DATETIME(6)", false, None),
    (MetaColumn::IsDeleted, "TINYINT", false, Some("\"0\"")),
    (MetaColumn::DeletedAt, "DATETIME(6)", true, None),
    (MetaColumn::WriteId, "BIGINT", false, None),
    (
        MetaColumn::WrittenAt,
        "DATETIME(6)",
        false,
        Some("CURRENT_TIMESTAMP(6)"),
    ),
];

const LOG_META_LAYOUT: [(MetaColumn, &str, bool, Option<&str>); 17] = [
    (MetaColumn::CdcDate, "DATE", false, None),
    (MetaColumn::SerialId, "BIGINT", false, None),
    (MetaColumn::Op, "CHAR(1)", false, None),
    (MetaColumn::CdcCreatedAt, "DATETIME(6)", false, None),
    (MetaColumn::Src, "VARCHAR(16)", false, None),
    (MetaColumn::Epoch, "INT", false, None),
    (MetaColumn::Seq, "LARGEINT", false, None),
    (MetaColumn::BatchId, "BIGINT", false, None),
    (MetaColumn::SplitId, "BIGINT", true, None),
    (MetaColumn::JobId, "BIGINT", false, None),
    (MetaColumn::Worker, "VARCHAR(64)", false, None),
    (MetaColumn::Label, "VARCHAR(128)", false, None),
    (MetaColumn::LogId, "BIGINT", false, None),
    (MetaColumn::ExtractedAt, "DATETIME(6)", false, None),
    (
        MetaColumn::IngestedAt,
        "DATETIME(6)",
        false,
        Some("CURRENT_TIMESTAMP(6)"),
    ),
    (MetaColumn::JsonPayload, "VARIANT", false, None),
    // Last on purpose: a log table created before this column existed is missing exactly
    // this trailing column, so `ensure` reports one "missing column" diff and nothing else
    // (an `ALTER TABLE ... ADD COLUMN` at the end then makes the layout match).
    (MetaColumn::CdcRowid, "VARCHAR(32)", true, None),
];

/// Log metadata columns that tables created before they existed lack, and that
/// [`rename::rename_meta_columns`](crate::rename::rename_meta_columns) adds on request.
/// All are nullable and last in [`LOG_META_LAYOUT`], so `ADD COLUMN` at the end matches.
pub const OPTIONAL_LOG_COLUMNS: [MetaColumn; 1] = [MetaColumn::CdcRowid];

/// Message for a log that lacks optional columns (`have` = its physical column names), or
/// `None` when none is missing.
pub fn missing_optional_log_columns(ddl: &TableDdl, have: &[&str]) -> Option<String> {
    let missing: Vec<String> = OPTIONAL_LOG_COLUMNS
        .iter()
        .map(|c| ddl.meta(*c).to_string())
        .filter(|n| !have.iter().any(|h| h.eq_ignore_ascii_case(n)))
        .collect();
    if missing.is_empty() {
        return None;
    }
    let b = &ddl.binding;
    Some(format!(
        "log table {}.{} lacks column(s) {}; time capture needs them. Add them with an approved \
         RenameMetaColumns job (target add_missing): `dse meta add-missing {} --reason ...`",
        b.log_db,
        b.log_table,
        missing.join(", "),
        b.schema.table
    ))
}

impl TableDdl {
    pub fn new(binding: TableBinding, raw_v_db: &str) -> Self {
        Self {
            binding,
            raw_v_db: raw_v_db.into(),
            source_types: BTreeMap::new(),
            options: DdlOptions::default(),
            raw_partition: None,
        }
    }

    /// Partition `raw` (and its shadow) by a unique key column (see the module docs).
    pub fn with_raw_partition(mut self, partition: Option<RawPartition>) -> Self {
        self.raw_partition = partition;
        self
    }

    /// Unique key columns whose Doris SQL type is `DATE` or `DATETIME` (valid candidates for
    /// `layout.raw_partition.column`).
    pub fn date_unique_key_columns(&self) -> Vec<String> {
        let Ok(cols) = self.source_columns() else {
            return Vec::new();
        };
        self.binding
            .schema
            .unique_key
            .iter()
            .filter(|k| {
                cols.iter()
                    .find(|c| &c.name == *k)
                    .is_some_and(|c| c.sql_type.to_ascii_uppercase().starts_with("DATE"))
            })
            .cloned()
            .collect()
    }

    /// `AUTO PARTITION BY RANGE (date_trunc(`col`, 'day'))` for the configured raw partition,
    /// or `None` when raw is unpartitioned. The column must be a unique key column of a DATE or
    /// DATETIME type (Doris partitions a UNIQUE KEY table only by key columns).
    pub fn raw_partition_clause(&self) -> Result<Option<String>> {
        let Some(p) = &self.raw_partition else {
            return Ok(None);
        };
        let s = &self.binding.schema;
        let key = s
            .unique_key
            .iter()
            .find(|k| k.eq_ignore_ascii_case(p.column.trim()))
            .ok_or_else(|| {
                Error::InvalidInput(format!(
                    "raw partition column {} of {} is not a unique key column ({})",
                    p.column,
                    s.table,
                    s.unique_key.join(", ")
                ))
            })?;
        let col = self
            .source_columns()?
            .into_iter()
            .find(|c| &c.name == key)
            .ok_or_else(|| Error::InvalidInput(format!("no column {key} in {}", s.table)))?;
        if !col.sql_type.to_ascii_uppercase().starts_with("DATE") {
            return Err(Error::InvalidInput(format!(
                "raw partition column {key} of {} has type {}; it must be DATE or DATETIME",
                s.table, col.sql_type
            )));
        }
        Ok(Some(format!(
            "AUTO PARTITION BY RANGE (date_trunc({}, '{}')) ()",
            identifier(key)?,
            p.granularity.as_str()
        )))
    }

    /// Doris type of one source column, e.g. from dse-source-oracle's `SourceColumn::doris_type`.
    pub fn with_source_type(mut self, column: &str, doris_type: &str) -> Self {
        self.source_types
            .insert(column.to_string(), doris_type.to_string());
        self
    }

    pub fn with_options(mut self, options: DdlOptions) -> Self {
        self.options = options;
        self
    }

    fn meta(&self, c: MetaColumn) -> &str {
        self.binding.schema.meta_name(c)
    }

    fn meta_column(
        &self,
        (c, t, nullable, default): (MetaColumn, &str, bool, Option<&str>),
    ) -> ExpectedColumn {
        ExpectedColumn {
            name: self.meta(c).to_string(),
            sql_type: t.into(),
            nullable,
            default: default.map(str::to_string),
            comment: Some(c.comment_tag()),
        }
    }

    /// Source columns in raw order: unique key columns first (in key order), then the rest.
    fn source_columns(&self) -> Result<Vec<ExpectedColumn>> {
        let s = &self.binding.schema;
        let keys = s.key_indices();
        let mut order = keys.clone();
        order.extend((0..s.columns.len()).filter(|i| !keys.contains(i)));
        order
            .into_iter()
            .map(|i| {
                let c = &s.columns[i];
                let is_key = s.unique_key.contains(&c.name);
                let sql_type = match self.source_types.get(&c.name) {
                    Some(t) => t.clone(),
                    None => match doris_type(&c.data_type)?.as_str() {
                        // STRING cannot be a key column.
                        "STRING" if is_key => "VARCHAR(65533)".into(),
                        t => t.to_string(),
                    },
                };
                if sql_type.contains(['\'', '`', ';']) {
                    return Err(Error::InvalidInput(format!(
                        "unsafe Doris type {sql_type} for {}",
                        c.name
                    )));
                }
                Ok(ExpectedColumn {
                    name: c.name.clone(),
                    sql_type,
                    nullable: c.nullable && !is_key,
                    default: None,
                    comment: None,
                })
            })
            .collect()
    }

    /// Expected definition of one log metadata column, if the log has it.
    pub fn log_column(&self, col: MetaColumn) -> Option<ExpectedColumn> {
        LOG_META_LAYOUT
            .iter()
            .find(|c| c.0 == col)
            .map(|c| self.meta_column(*c))
    }

    /// Preflight for switching a table to time capture: the log must already have every
    /// column in [`OPTIONAL_LOG_COLUMNS`]. It only reads; it never alters. The error names the
    /// operation that adds them (an approved `RenameMetaColumns` job with target `add_missing`,
    /// CLI `dse meta add-missing`).
    pub async fn require_optional_log_columns(&self, doris: &Doris) -> Result<()> {
        let b = &self.binding;
        let have = columns(doris, &b.log_db, &b.log_table).await?;
        let names: Vec<&str> = have.iter().map(|c| c.name.as_str()).collect();
        missing_optional_log_columns(self, &names).map_or(Ok(()), |m| Err(Error::InvalidInput(m)))
    }

    fn raw_identity_diffs(&self, create: &str) -> Vec<LayoutDiff> {
        let b = &self.binding;
        let mut diffs = Vec::new();
        {
            let actual_key = parse_unique_key(create);
            let expected_key = &self.binding.schema.unique_key;
            if !actual_key
                .as_ref()
                .is_some_and(|key| same_key(expected_key, key))
            {
                diffs.push(LayoutDiff {
                    object: format!("{}.{}", b.raw_db, b.raw_table),
                    column: None,
                    what: UNIQUE_KEY_DIFF.into(),
                    expected: expected_key.join(","),
                    actual: actual_key.map_or_else(|| "absent".into(), |key| key.join(",")),
                });
            }
        }
        let want = format!(
            "\"function_column.sequence_col\" = \"{}\"",
            self.meta(MetaColumn::Seq)
        );
        for (what, needle) in [
            (SEQUENCE_COLUMN_DIFF, want.as_str()),
            (
                MERGE_ON_WRITE_DIFF,
                "\"enable_unique_key_merge_on_write\" = \"true\"",
            ),
        ] {
            if !create.contains(needle) {
                diffs.push(LayoutDiff {
                    object: format!("{}.{}", b.raw_db, b.raw_table),
                    column: None,
                    what: what.into(),
                    expected: needle.into(),
                    actual: "absent".into(),
                });
            }
        }
        diffs
    }

    pub fn log_columns(&self) -> Vec<ExpectedColumn> {
        LOG_META_LAYOUT
            .iter()
            .map(|c| self.meta_column(*c))
            .collect()
    }

    pub fn raw_columns(&self) -> Result<Vec<ExpectedColumn>> {
        let mut cols = self.source_columns()?;
        cols.extend(RAW_META_LAYOUT.iter().map(|c| self.meta_column(*c)));
        Ok(cols)
    }

    /// Source columns exposed by `raw_v`, in raw order.
    pub fn raw_v_columns(&self) -> Result<Vec<String>> {
        Ok(self.source_columns()?.into_iter().map(|c| c.name).collect())
    }

    fn buckets(&self) -> String {
        match self.options.buckets {
            Some(n) => n.to_string(),
            None => "AUTO".into(),
        }
    }

    fn defs(cols: &[ExpectedColumn]) -> Result<String> {
        Ok(cols
            .iter()
            .map(|c| c.definition().map(|d| format!("    {d}")))
            .collect::<Result<Vec<_>>>()?
            .join(",\n"))
    }

    pub fn log_sql(&self) -> Result<String> {
        let b = &self.binding;
        let date = identifier(self.meta(MetaColumn::CdcDate))?;
        let serial = identifier(self.meta(MetaColumn::SerialId))?;
        let mut props: Vec<(String, String)> = Vec::new();
        if let Some(r) = self.options.replication_num {
            props.push(("replication_num".into(), r.to_string()));
        }
        Ok(format!(
            "CREATE TABLE IF NOT EXISTS {} (\n{}\n)\nDUPLICATE KEY({date}, {serial})\n\
             AUTO PARTITION BY RANGE (date_trunc({date}, 'day')) ()\n\
             DISTRIBUTED BY HASH({serial}) BUCKETS {}{}",
            b.log()?,
            Self::defs(&self.log_columns())?,
            self.buckets(),
            properties(&props)
        ))
    }

    /// `SHOW CREATE TABLE` fragments the log table must contain, and ones it must not.
    pub fn log_create_checks(&self) -> Result<Vec<(&'static str, String, bool)>> {
        let date = identifier(self.meta(MetaColumn::CdcDate))?;
        Ok(vec![
            (
                "auto partition by cdc_date day",
                format!("AUTO PARTITION BY RANGE (date_trunc({date}, 'day'))"),
                true,
            ),
            (
                "no dynamic partition window",
                "\"dynamic_partition.enable\" = \"true\"".into(),
                false,
            ),
        ])
    }

    pub fn raw_sql(&self) -> Result<String> {
        self.raw_sql_for(RawTarget::Live, true)
    }

    /// `CREATE TABLE` of the shadow with the configured layout (no `IF NOT EXISTS`: like
    /// `CREATE TABLE ... LIKE`, it fails when a shadow exists). DataInit uses it instead of
    /// `LIKE` when the live table's partitioning differs from the configured one.
    pub fn shadow_sql(&self) -> Result<String> {
        self.raw_sql_for(RawTarget::Shadow, false)
    }

    fn raw_sql_for(&self, target: RawTarget, if_not_exists: bool) -> Result<String> {
        let s = &self.binding.schema;
        let keys = s
            .unique_key
            .iter()
            .map(|k| identifier(k))
            .collect::<Result<Vec<_>>>()?
            .join(", ");
        let mut props = vec![
            (
                "enable_unique_key_merge_on_write".to_string(),
                "true".to_string(),
            ),
            (
                "function_column.sequence_col".into(),
                self.meta(MetaColumn::Seq).to_string(),
            ),
        ];
        if let Some(r) = self.options.replication_num {
            props.push(("replication_num".into(), r.to_string()));
        }
        let partition = self
            .raw_partition_clause()?
            .map(|c| format!("{c}\n"))
            .unwrap_or_default();
        Ok(format!(
            "CREATE TABLE {}{} (\n{}\n)\nUNIQUE KEY({keys})\n{partition}\
             DISTRIBUTED BY HASH({keys}) BUCKETS {}{}",
            if if_not_exists { "IF NOT EXISTS " } else { "" },
            self.binding.raw(target)?,
            Self::defs(&self.raw_columns()?)?,
            self.buckets(),
            properties(&props)
        ))
    }

    pub fn raw_v_sql(&self) -> Result<String> {
        let cols = self
            .raw_v_columns()?
            .iter()
            .map(|c| identifier(c))
            .collect::<Result<Vec<_>>>()?
            .join(", ");
        Ok(format!(
            "CREATE VIEW IF NOT EXISTS {} AS SELECT {cols} FROM {} WHERE {} = 0",
            qualified(&self.raw_v_db, &self.binding.raw_table)?,
            self.binding.raw(RawTarget::Live)?,
            identifier(self.meta(MetaColumn::IsDeleted))?
        ))
    }

    /// Create missing objects and report how existing ones differ from the expected layout.
    /// Existing objects are never altered.
    pub async fn ensure(&self, doris: &Doris) -> Result<DdlReport> {
        let b = &self.binding;
        let mut diffs = Vec::new();
        let state = |db: &str, t: &str| {
            let (db, t) = (db.to_string(), t.to_string());
            async move { exists(&db, &t, doris).await }
        };
        let log_state = state(&b.log_db, &b.log_table).await?;
        let raw_state = state(&b.raw_db, &b.raw_table).await?;
        let view_state = state(&self.raw_v_db, &b.raw_table).await?;
        let mut conn = doris.sql.get_conn().await.map_err(err)?;
        if log_state == ObjectState::Created {
            conn.query_drop(self.log_sql()?).await.map_err(err)?;
        }
        if raw_state == ObjectState::Created {
            conn.query_drop(self.raw_sql()?).await.map_err(err)?;
        }
        if view_state == ObjectState::Created {
            conn.query_drop(self.raw_v_sql()?).await.map_err(err)?;
        }
        drop(conn); // Metadata helpers acquire from the same bounded pool.
        let actual = |db: &str, t: &str| {
            let (db, t) = (db.to_string(), t.to_string());
            async move { columns(doris, &db, &t).await }
        };
        compare(
            &format!("{}.{}", b.log_db, b.log_table),
            &self.log_columns(),
            &actual(&b.log_db, &b.log_table).await?,
            &mut diffs,
        );
        compare(
            &format!("{}.{}", b.raw_db, b.raw_table),
            &self.raw_columns()?,
            &actual(&b.raw_db, &b.raw_table).await?,
            &mut diffs,
        );
        let view_object = format!("{}.{}", self.raw_v_db, b.raw_table);
        let view_cols: Vec<String> = actual(&self.raw_v_db, &b.raw_table)
            .await?
            .into_iter()
            .map(|c| c.name)
            .collect();
        let expected_view = self.raw_v_columns()?;
        if view_cols != expected_view {
            diffs.push(LayoutDiff {
                object: view_object,
                column: None,
                what: "columns".into(),
                expected: expected_view.join(","),
                actual: view_cols.join(","),
            });
        }
        let mut conn = doris.sql.get_conn().await.map_err(err)?;
        let create: Option<(String, String)> = conn
            .query_first(format!("SHOW CREATE TABLE {}", b.raw(RawTarget::Live)?))
            .await
            .map_err(err)?;
        let create = create.map(|c| c.1).unwrap_or_default();
        diffs.extend(self.raw_identity_diffs(&create));
        let want_partition = self.raw_partition_clause()?;
        let have_partition = auto_partition_clause(&create);
        if raw_state == ObjectState::Existing
            && !same_partition(want_partition.as_deref(), have_partition.as_deref())
        {
            diffs.push(LayoutDiff {
                object: format!("{}.{}", b.raw_db, b.raw_table),
                column: None,
                what: "raw partition (applied by the next DataInit)".into(),
                expected: want_partition.unwrap_or_else(|| "unpartitioned".into()),
                actual: have_partition.unwrap_or_else(|| "unpartitioned".into()),
            });
        }
        let log_create: Option<(String, String)> = conn
            .query_first(format!("SHOW CREATE TABLE {}", b.log()?))
            .await
            .map_err(err)?;
        let log_create = log_create.map(|c| c.1).unwrap_or_default();
        for (what, needle, present) in self.log_create_checks()? {
            if log_create.contains(&needle) != present {
                diffs.push(LayoutDiff {
                    object: format!("{}.{}", b.log_db, b.log_table),
                    column: None,
                    what: what.into(),
                    expected: if present {
                        needle.clone()
                    } else {
                        format!("no {needle}")
                    },
                    actual: if present { "absent".into() } else { needle },
                });
            }
        }
        Ok(DdlReport {
            log: log_state,
            raw: raw_state,
            raw_v: view_state,
            diffs,
        })
    }
}

/// The `AUTO PARTITION BY RANGE (...)` clause of a `SHOW CREATE TABLE` text, if any.
pub fn auto_partition_clause(create: &str) -> Option<String> {
    const HEAD: &str = "AUTO PARTITION BY RANGE";
    let at = create.find(HEAD)?;
    let rest = &create[at + HEAD.len()..];
    let open = rest.find('(')?;
    let mut depth = 0usize;
    for (i, ch) in rest.char_indices().skip(open) {
        match ch {
            '(' => depth += 1,
            ')' => {
                depth -= 1;
                if depth == 0 {
                    return Some(format!("{HEAD} {}", rest[open..=i].trim()));
                }
            }
            _ => {}
        }
    }
    None
}

/// Whether two partition clauses mean the same partitioning (whitespace, case and a trailing
/// `()` of explicit partitions ignored).
pub fn same_partition(want: Option<&str>, have: Option<&str>) -> bool {
    let norm = |s: &str| {
        let n: String = s
            .chars()
            .filter(|c| !c.is_whitespace() && *c != '`')
            .collect::<String>()
            .to_ascii_lowercase();
        n.strip_suffix("()").map(str::to_string).unwrap_or(n)
    };
    match (want, have) {
        (None, None) => true,
        (Some(a), Some(b)) => norm(a) == norm(b),
        _ => false,
    }
}

/// [`LayoutDiff::what`] of a raw table whose `UNIQUE KEY` differs from the expected key.
pub const UNIQUE_KEY_DIFF: &str = "unique key";
pub const SEQUENCE_COLUMN_DIFF: &str = "sequence column";
pub const MERGE_ON_WRITE_DIFF: &str = "merge on write";

/// The `UNIQUE KEY(...)` columns of a `SHOW CREATE TABLE` text (`None`: not a unique-key
/// table or not parseable).
pub fn parse_unique_key(create: &str) -> Option<Vec<String>> {
    let upper = create.to_ascii_uppercase();
    let at = upper.find("UNIQUE KEY(")? + "UNIQUE KEY(".len();
    let end = at + create[at..].find(')')?;
    let cols: Vec<String> = create[at..end]
        .split(',')
        .map(|c| c.trim().trim_matches('`').trim().to_string())
        .filter(|c| !c.is_empty())
        .collect();
    (!cols.is_empty()).then_some(cols)
}

/// Same key columns, ignoring case and order (a reordered `uk_cols` names the same key; the
/// column order itself is reported as a `position` difference).
fn same_key(expected: &[String], actual: &[String]) -> bool {
    let norm = |v: &[String]| {
        let mut v: Vec<String> = v.iter().map(|c| c.to_ascii_uppercase()).collect();
        v.sort();
        v
    };
    norm(expected) == norm(actual)
}

async fn exists(db: &str, table: &str, doris: &Doris) -> Result<ObjectState> {
    let mut conn = doris.sql.get_conn().await.map_err(err)?;
    let n: Option<u64> = conn
        .exec_first(
            "SELECT COUNT(*) FROM information_schema.tables WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?",
            (db, table),
        )
        .await
        .map_err(err)?;
    Ok(if n.unwrap_or(0) > 0 {
        ObjectState::Existing
    } else {
        ObjectState::Created
    })
}

/// A column as Doris reports it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActualColumn {
    pub name: String,
    pub sql_type: String,
    pub nullable: bool,
    pub comment: String,
}

pub async fn columns(doris: &Doris, db: &str, table: &str) -> Result<Vec<ActualColumn>> {
    let mut conn = doris.sql.get_conn().await.map_err(err)?;
    let rows: Vec<(String, String, String, Option<String>)> = conn
        .exec(
            "SELECT COLUMN_NAME, COLUMN_TYPE, IS_NULLABLE, COLUMN_COMMENT \
             FROM information_schema.columns WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? \
             ORDER BY ORDINAL_POSITION",
            (db, table),
        )
        .await
        .map_err(err)?;
    Ok(rows
        .into_iter()
        .map(|(name, sql_type, nullable, comment)| ActualColumn {
            name,
            sql_type,
            nullable: nullable.eq_ignore_ascii_case("YES"),
            comment: comment.unwrap_or_default(),
        })
        .collect())
}

/// Canonical spelling of a Doris type for comparison (`information_schema` reports
/// `decimalv3(18,3)`, `datetimev2(6)`, `varchar(64)`, `text` for STRING, ...).
pub fn normalize_type(t: &str) -> String {
    let t = t.trim().to_ascii_lowercase().replace(' ', "");
    let t = t
        .replace("decimalv3", "decimal")
        .replace("datetimev2", "datetime")
        .replace("datev2", "date");
    match t.as_str() {
        "string" | "text" => "string".into(),
        "datetime(0)" => "datetime".into(),
        "int(11)" => "int".into(),
        "bigint(20)" => "bigint".into(),
        "tinyint(4)" => "tinyint".into(),
        "smallint(6)" => "smallint".into(),
        "largeint(40)" => "largeint".into(),
        "char" => "char(1)".into(),
        _ => t,
    }
}

/// Differences between expected and actual columns (order, type, nullability, meta comment).
pub fn compare(
    object: &str,
    expected: &[ExpectedColumn],
    actual: &[ActualColumn],
    diffs: &mut Vec<LayoutDiff>,
) {
    let mut push = |column: &str, what: &str, e: String, a: String| {
        diffs.push(LayoutDiff {
            object: object.into(),
            column: Some(column.into()),
            what: what.into(),
            expected: e,
            actual: a,
        });
    };
    let by_name: BTreeMap<String, (usize, &ActualColumn)> = actual
        .iter()
        .enumerate()
        .map(|(i, c)| (c.name.to_ascii_lowercase(), (i, c)))
        .collect();
    for (i, e) in expected.iter().enumerate() {
        let Some((pos, a)) = by_name.get(&e.name.to_ascii_lowercase()) else {
            push(&e.name, "missing column", e.sql_type.clone(), String::new());
            continue;
        };
        if *pos != i {
            push(&e.name, "position", i.to_string(), pos.to_string());
        }
        if normalize_type(&e.sql_type) != normalize_type(&a.sql_type) {
            push(&e.name, "type", e.sql_type.clone(), a.sql_type.clone());
        }
        if e.nullable != a.nullable {
            push(
                &e.name,
                "nullable",
                e.nullable.to_string(),
                a.nullable.to_string(),
            );
        }
        if let Some(c) = &e.comment
            && !a.comment.starts_with(c.as_str())
        {
            push(&e.name, "comment", c.clone(), a.comment.clone());
        }
    }
    for a in actual {
        if !expected
            .iter()
            .any(|e| e.name.eq_ignore_ascii_case(&a.name))
        {
            push(&a.name, "extra column", String::new(), a.sql_type.clone());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use dse_engine::testkit::{lot_schema, lot_schema_with_meta, renamed_meta};

    fn golden(name: &str, sql: &str) {
        let path = format!("{}/tests/golden/{name}", env!("CARGO_MANIFEST_DIR"));
        let text = format!("{sql}\n");
        if std::env::var("DSE_BLESS").as_deref() == Ok("1") {
            std::fs::write(&path, &text).unwrap();
        }
        assert_eq!(std::fs::read_to_string(&path).unwrap(), text, "{path}");
    }

    fn ddl(meta: bool) -> TableDdl {
        let schema = if meta {
            lot_schema_with_meta("mfg__lot", renamed_meta())
        } else {
            lot_schema("mfg__lot")
        };
        TableDdl::new(TableBinding::new(schema, "log", "raw"), "raw_v")
            .with_source_type("LOT_ID", "VARCHAR(192)")
    }

    #[test]
    fn matching_raw_columns_do_not_hide_missing_write_semantics() {
        let ddl = ddl(false);
        let raw = ddl.raw_sql().unwrap();
        assert!(ddl.raw_identity_diffs(&raw).is_empty());
        for (changed, what) in [
            (raw.replace("UNIQUE KEY", "DUPLICATE KEY"), UNIQUE_KEY_DIFF),
            (
                raw.replace("enable_unique_key_merge_on_write", "unrelated"),
                MERGE_ON_WRITE_DIFF,
            ),
            (
                raw.replace("function_column.sequence_col", "unrelated"),
                SEQUENCE_COLUMN_DIFF,
            ),
        ] {
            assert_eq!(ddl.raw_identity_diffs(&changed)[0].what, what);
        }
    }

    #[test]
    fn ddl_golden_default_names() {
        let d = ddl(false);
        golden(
            "ddl_default.sql",
            &[d.log_sql(), d.raw_sql(), d.raw_v_sql()]
                .into_iter()
                .collect::<Result<Vec<_>>>()
                .unwrap()
                .join(";\n\n"),
        );
    }

    #[test]
    fn bucket_policy_defaults_to_auto_and_overrides_per_table() {
        let p = BucketPolicy::parse(None, None).unwrap();
        assert_eq!(p.options_for("T", Some(3)).buckets, None);
        let auto_sql = ddl(false)
            .with_options(p.options_for("LOT", Some(3)))
            .log_sql()
            .unwrap();
        assert!(auto_sql.contains("BUCKETS AUTO"), "{auto_sql}");

        let p = BucketPolicy::parse(Some("1"), Some("BIG=16, other=auto")).unwrap();
        assert_eq!(p.options_for("X", None).buckets, Some(1));
        assert_eq!(p.options_for("BIG", None).buckets, Some(16));
        assert_eq!(p.options_for("other", None).buckets, None);
        let sql = ddl(false)
            .with_options(p.options_for("BIG", None))
            .raw_sql()
            .unwrap();
        assert!(sql.contains("BUCKETS 16"), "{sql}");
    }

    #[test]
    fn bucket_policy_rejects_bad_values() {
        for bad in ["0", "-1", "1025", "x", ""] {
            assert!(BucketPolicy::parse_buckets(bad).is_err(), "{bad}");
        }
        assert!(BucketPolicy::parse(None, Some("t")).is_err());
        assert!(BucketPolicy::parse(None, Some("=4")).is_err());
        assert!(BucketPolicy::parse(Some("abc"), None).is_err());
    }

    #[test]
    fn ddl_golden_renamed_names() {
        let d = ddl(true).with_options(DdlOptions {
            buckets: Some(4),
            replication_num: Some(1),
        });
        let all = [d.log_sql(), d.raw_sql(), d.raw_v_sql()]
            .into_iter()
            .collect::<Result<Vec<_>>>()
            .unwrap()
            .join(";\n\n");
        golden("ddl_renamed.sql", &all);
        assert!(!all.contains("`__seq`") && !all.contains("`__is_deleted`"));
        assert!(all.contains("\"function_column.sequence_col\" = \"chg_seq\""));
        assert!(all.contains("WHERE `chg_deleted` = 0"));
    }

    #[test]
    fn raw_layout_keys_first_and_comments() {
        let d = ddl(false);
        let raw = d.raw_columns().unwrap();
        assert_eq!(raw[0].name, "LOT_ID");
        assert_eq!(raw[1].name, "STEP_NO");
        assert!(!raw[0].nullable);
        let meta: Vec<_> = raw.iter().filter(|c| c.comment.is_some()).collect();
        assert_eq!(meta.len(), 18);
        assert!(
            meta.iter()
                .all(|c| c.comment.as_deref().unwrap().starts_with("dse:meta="))
        );
        assert_eq!(d.log_columns().len(), 17);
        let last = d.log_columns().pop().unwrap();
        assert_eq!(
            (last.name.as_str(), last.sql_type.as_str(), last.nullable),
            ("__cdc_rowid", "VARCHAR(32)", true)
        );
        assert_eq!(last.comment.as_deref(), Some("dse:meta=cdc_rowid"));
        assert!(
            d.raw_v_columns()
                .unwrap()
                .iter()
                .all(|c| !c.starts_with("__"))
        );
    }

    #[test]
    fn unique_key_is_parsed_from_show_create_table() {
        let create = "CREATE TABLE `lot` (\n  `LOT_ID` varchar(64) NOT NULL,\n  `SEQ_NO` bigint NOT NULL\n) ENGINE=OLAP\nUNIQUE KEY(`LOT_ID`, `SEQ_NO`)\nDISTRIBUTED BY HASH(`LOT_ID`, `SEQ_NO`) BUCKETS 8";
        assert_eq!(
            parse_unique_key(create),
            Some(vec!["LOT_ID".to_string(), "SEQ_NO".to_string()])
        );
        assert_eq!(
            parse_unique_key("CREATE TABLE t (a int) DUPLICATE KEY(`a`)"),
            None
        );
        assert_eq!(parse_unique_key(""), None);
        assert!(same_key(&["lot_id".into()], &["LOT_ID".into()]));
        assert!(same_key(
            &["SEQ_NO".into(), "LOT_ID".into()],
            &["LOT_ID".into(), "SEQ_NO".into()]
        ));
        assert!(!same_key(&["SEQ_NO".into()], &["LOT_ID".into()]));
        assert!(!same_key(
            &["LOT_ID".into()],
            &["LOT_ID".into(), "SEQ_NO".into()]
        ));
    }

    #[test]
    fn compare_reports_differences() {
        let d = ddl(false);
        let exp = d.raw_columns().unwrap();
        let mut act: Vec<ActualColumn> = exp
            .iter()
            .map(|c| ActualColumn {
                name: c.name.clone(),
                sql_type: c
                    .sql_type
                    .to_ascii_lowercase()
                    .replace("decimal", "decimalv3"),
                nullable: c.nullable,
                comment: c.comment.clone().unwrap_or_default(),
            })
            .collect();
        let mut diffs = Vec::new();
        compare("raw.t", &exp, &act, &mut diffs);
        assert!(diffs.is_empty(), "{diffs:?}");
        act[2].sql_type = "decimalv3(10,2)".into();
        act[3].nullable = !act[3].nullable;
        let seq = act.iter().position(|c| c.name == "__seq").unwrap();
        act[seq].comment = "sequence".into();
        act.push(ActualColumn {
            name: "EXTRA".into(),
            sql_type: "int".into(),
            nullable: true,
            comment: String::new(),
        });
        act.remove(0);
        compare("raw.t", &exp, &act, &mut diffs);
        let kinds: Vec<&str> = diffs.iter().map(|d| d.what.as_str()).collect();
        for k in [
            "missing column",
            "type",
            "nullable",
            "comment",
            "extra column",
            "position",
        ] {
            assert!(kinds.contains(&k), "{k} in {kinds:?}");
        }
    }

    /// Lot columns keyed by (`LOT_ID`, `UPDATED_AT`), so the datetime can partition raw.
    fn partitioned(p: Option<RawPartition>) -> TableDdl {
        use arrow::datatypes::{DataType, TimeUnit};
        use dse_engine::payload::{CdcColumns, ColumnDef, TableSchema};
        let cols = vec![
            ColumnDef::new("LOT_ID", DataType::Utf8, false),
            ColumnDef::new(
                "UPDATED_AT",
                DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                false,
            ),
            ColumnDef::new("QTY", DataType::Decimal128(18, 3), false),
        ];
        let schema = TableSchema::new(
            "mfg__lot_hist",
            cols,
            ["LOT_ID", "UPDATED_AT"],
            CdcColumns::default(),
            dse_core::meta_columns::MetaColumnNames::defaults(),
        )
        .unwrap();
        TableDdl::new(
            TableBinding::new(std::sync::Arc::new(schema), "log", "raw"),
            "raw_v",
        )
        .with_source_type("LOT_ID", "VARCHAR(192)")
        .with_raw_partition(p)
    }

    #[test]
    fn ddl_golden_partitioned_raw() {
        use dse_core::PartitionGranularity::{Day, Month};
        let d = partitioned(Some(RawPartition::new("updated_at", Day)));
        let raw = d.raw_sql().unwrap();
        golden("ddl_raw_partitioned.sql", &raw);
        assert!(raw.contains(
            "UNIQUE KEY(`LOT_ID`, `UPDATED_AT`)\nAUTO PARTITION BY RANGE \
             (date_trunc(`UPDATED_AT`, 'day')) ()\nDISTRIBUTED BY"
        ));
        // The shadow gets the same layout, without IF NOT EXISTS (it must not exist yet).
        let shadow = d.shadow_sql().unwrap();
        assert!(shadow.starts_with("CREATE TABLE `raw`.`mfg__lot_hist__shadow` ("));
        assert_eq!(
            shadow.replace("CREATE TABLE `raw`.`mfg__lot_hist__shadow`", ""),
            raw.replace("CREATE TABLE IF NOT EXISTS `raw`.`mfg__lot_hist`", "")
        );
        let month = partitioned(Some(RawPartition::new("UPDATED_AT", Month)));
        assert!(
            month
                .raw_sql()
                .unwrap()
                .contains("date_trunc(`UPDATED_AT`, 'month')")
        );
        // Unpartitioned tables are unchanged.
        let plain = partitioned(None).raw_sql().unwrap();
        assert!(!plain.contains("PARTITION"));
        assert_eq!(partitioned(None).raw_partition_clause().unwrap(), None);
    }

    #[test]
    fn raw_partition_column_must_be_a_date_key_column() {
        use dse_core::PartitionGranularity::Day;
        let not_key = partitioned(Some(RawPartition::new("QTY", Day)));
        assert!(
            not_key
                .raw_sql()
                .unwrap_err()
                .to_string()
                .contains("unique key")
        );
        let not_date = partitioned(Some(RawPartition::new("LOT_ID", Day)));
        assert!(not_date.raw_sql().unwrap_err().to_string().contains("DATE"));
    }

    #[test]
    fn partition_clause_is_read_back_from_show_create() {
        let create = "CREATE TABLE `lot` (\n  `LOT_ID` varchar(192) NOT NULL\n) ENGINE=OLAP\n\
            UNIQUE KEY(`LOT_ID`, `UPDATED_AT`)\n\
            AUTO PARTITION BY RANGE (date_trunc(`UPDATED_AT`, 'day'))\n\
            (PARTITION p20260101000000 VALUES [('2026-01-01 00:00:00'), ('2026-01-02 00:00:00')))\n\
            DISTRIBUTED BY HASH(`LOT_ID`) BUCKETS 1";
        let have = auto_partition_clause(create).unwrap();
        assert_eq!(
            have,
            "AUTO PARTITION BY RANGE (date_trunc(`UPDATED_AT`, 'day'))"
        );
        let want = partitioned(Some(RawPartition::new(
            "UPDATED_AT",
            dse_core::PartitionGranularity::Day,
        )))
        .raw_partition_clause()
        .unwrap();
        assert!(same_partition(want.as_deref(), Some(&have)));
        assert!(!same_partition(
            Some("AUTO PARTITION BY RANGE (date_trunc(`UPDATED_AT`, 'month')) ()"),
            Some(&have)
        ));
        assert!(!same_partition(None, Some(&have)));
        assert!(same_partition(
            None,
            auto_partition_clause("CREATE TABLE t (a int)").as_deref()
        ));
    }

    #[test]
    fn rejects_unsafe_source_type() {
        let d = ddl(false).with_source_type("NOTE", "STRING; DROP TABLE x");
        assert!(d.raw_sql().is_err());
    }
}

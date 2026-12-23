//! Registry of approved SQL functions. Extend it when adding a SQL builder:
//! the lint then checks the builder's body and accepts its result as SQL.

/// A function that produces SQL text (builder) or forwards SQL text to the
/// `oracle` crate (sink).
#[derive(Debug, Clone, Copy)]
pub struct SqlFn {
    /// Workspace-relative file that defines the function.
    pub file: &'static str,
    pub name: &'static str,
    /// Parameters that carry SQL text or fragments. Inside the function they
    /// are trusted; every caller must pass traceable SQL in these positions.
    pub sql_params: &'static [&'static str],
}

impl SqlFn {
    /// Function identifier without a `Type::` qualifier.
    pub fn fn_name(&self) -> &'static str {
        self.name.rsplit("::").next().unwrap_or(self.name)
    }
}

const fn b(file: &'static str, name: &'static str) -> SqlFn {
    SqlFn {
        file,
        name,
        sql_params: &[],
    }
}

const fn bp(file: &'static str, name: &'static str, sql_params: &'static [&'static str]) -> SqlFn {
    SqlFn {
        file,
        name,
        sql_params,
    }
}

pub struct Registry {
    pub builders: &'static [SqlFn],
    pub sinks: &'static [SqlFn],
    pub ident_fns: &'static [(&'static str, &'static str)],
    pub placeholder_fns: &'static [(&'static str, &'static str)],
    pub int_consts: &'static [(&'static str, &'static str)],
    pub fixture_crates: &'static [(&'static str, &'static str)],
    /// `(file, field, reason)`: struct fields that hold SQL fragments. Every
    /// struct literal in that file must initialize them with traceable SQL.
    pub sql_fields: &'static [(&'static str, &'static str, &'static str)],
    /// `(file, type, reason)`: impl blocks whose methods forward their `sql`
    /// argument verbatim to the `oracle` crate (the runtime guard wrapper).
    pub forwarders: &'static [(&'static str, &'static str, &'static str)],
}

impl Registry {
    pub fn builder(&self, file: &str, name: &str) -> Option<&SqlFn> {
        self.builders
            .iter()
            .find(|f| f.file == file && f.fn_name() == name)
    }
    pub fn sink(&self, file: &str, name: &str) -> Option<&SqlFn> {
        self.sinks
            .iter()
            .find(|f| f.file == file && f.fn_name() == name)
    }
    pub fn builder_named(&self, name: &str) -> Option<&SqlFn> {
        self.builders.iter().find(|f| f.fn_name() == name)
    }
    pub fn sink_named(&self, name: &str) -> Option<&SqlFn> {
        self.sinks.iter().find(|f| f.fn_name() == name)
    }
    pub fn sql_field(&self, file: &str, field: &str) -> Option<&'static str> {
        self.sql_fields
            .iter()
            .find(|(f, n, _)| *f == file && *n == field)
            .map(|(_, _, r)| *r)
    }
    pub fn is_ident_fn(&self, name: &str) -> bool {
        self.ident_fns.iter().any(|(n, _)| *n == name)
    }
    pub fn is_placeholder_fn(&self, name: &str) -> bool {
        self.placeholder_fns.iter().any(|(n, _)| *n == name)
    }
}

const SRC_SQL: &str = "crates/dse-source-oracle/src/sql.rs";

pub const REGISTRY: Registry = Registry {
    builders: BUILDERS,
    sinks: SINKS,
    ident_fns: IDENT_FNS,
    placeholder_fns: PLACEHOLDER_FNS,
    int_consts: INT_CONSTS,
    fixture_crates: FIXTURE_CRATES,
    sql_fields: SQL_FIELDS,
    forwarders: &[(
        SRC_CONFIG,
        "OracleConn",
        "runtime guard: checks then forwards SQL; callers are linted call sites",
    )],
};

pub const SQL_FIELDS: &[(&str, &str, &str)] = &[
    (
        "crates/dse-reconcile/src/oracle_side.rs",
        "table",
        "KeyTable of quoted identifiers from KeyTable::oracle",
    ),
    (
        "crates/dse-reconcile/src/sql.rs",
        "table",
        "quoted owner.table",
    ),
    (
        "crates/dse-reconcile/src/sql.rs",
        "serial",
        "quoted serial column",
    ),
    ("crates/dse-reconcile/src/sql.rs", "op", "quoted op column"),
];

/// Functions whose result is a validated, quoted Oracle identifier.
pub const IDENT_FNS: &[(&str, &str)] = &[
    (
        "quote_ident",
        "dse-source-oracle config: validates [A-Za-z_][A-Za-z0-9_$#]*, quotes",
    ),
    (
        "validate_ident",
        "dse-source-oracle config: same validation, upper-cased, unquoted",
    ),
    ("quote_oracle_ident", "alias of quote_ident in dse-dq"),
    ("quote_oracle", "alias of quote_ident in dse-reconcile"),
    (
        "quote_doris",
        "dse-reconcile Doris identifier (KeyTable::doris shares the struct)",
    ),
];

/// Functions that return bind placeholders only (`:1, :2, ...`).
pub const PLACEHOLDER_FNS: &[(&str, &str)] =
    &[("placeholders", "`:1, ..., :n` for one bucket size")];

/// Integer constants that may be written into SQL text, with the reason the
/// value set is fixed.
pub const INT_CONSTS: &[(&str, &str)] = &[
    (
        "CHECKSUM_MOD",
        "reconcile checksum modulus; a compile-time constant, same on both sides",
    ),
    (
        "CHECKSUM_SERIAL_MUL",
        "reconcile checksum multiplier; compile-time constant",
    ),
    (
        "CHECKSUM_HIGH_MUL",
        "reconcile checksum multiplier; compile-time constant",
    ),
    (
        "CHECKSUM_OP_MUL",
        "reconcile checksum multiplier; compile-time constant",
    ),
];

/// Crates whose whole source is a test harness (fixture mode).
pub const FIXTURE_CRATES: &[(&str, &str)] = &[
    (
        "dse-systest",
        "system tests; creates disposable fixture schemas",
    ),
    (
        "dse-bench",
        "benchmark harness; creates and fills disposable fixture tables",
    ),
];

const SRC_DICT: &str = "crates/dse-source-oracle/src/dict.rs";
const SRC_CONFIG: &str = "crates/dse-source-oracle/src/config.rs";
const SRC_META: &str = "crates/dse-source-oracle/src/metadata.rs";
const SRC_PLANNER: &str = "crates/dse-source-oracle/src/planner.rs";
const SRC_PURGE: &str = "crates/dse-source-oracle/src/purge.rs";
const DQ_SQLGEN: &str = "crates/dse-dq/src/sqlgen.rs";
const RECON_SQL: &str = "crates/dse-reconcile/src/sql.rs";
const RECON_ORACLE: &str = "crates/dse-reconcile/src/oracle_side.rs";
const PIPE_SOURCE: &str = "crates/dse-pipeline/src/source.rs";

/// Approved SQL builders. Calls match on the last path segment (or the last
/// two for `Type::name` entries). Each body is linted with builder rules.
pub const BUILDERS: &[SqlFn] = &[
    // dse-source-oracle sql.rs (other workers add builders here: append).
    b(SRC_SQL, "format_table_ref"),
    b(SRC_SQL, "format_column_list"),
    b(SRC_SQL, "select_item"),
    b(SRC_SQL, "format_select_list"),
    b(SRC_SQL, "build_snapshot_query"),
    b(SRC_SQL, "cdc_idents"),
    b(SRC_SQL, "build_cdc_tail_query"),
    b(SRC_SQL, "build_cdc_serial_range_query"),
    b(SRC_SQL, "build_cdc_exact_serial_query"),
    b(SRC_SQL, "build_cdc_holes_queries"),
    b(SRC_SQL, "build_incremental_query"),
    bp(SRC_SQL, "build_sample_block_ntile_sql", &["key_expr"]),
    b(SRC_SQL, "build_index_ffs_ntile_sql"),
    b(SRC_SQL, "build_serial_minmax_query"),
    b(SRC_SQL, "build_serial_probe_query"),
    b(SRC_SQL, "build_change_probe_queries"),
    // Time capture mode (tc-reader).
    b(SRC_SQL, "format_time_cdc_select_list"),
    b(SRC_SQL, "time_cdc_range_predicate"),
    b(SRC_SQL, "time_cdc_bucket_expr"),
    b(SRC_SQL, "time_cdc_max_expr"),
    b(SRC_SQL, "time_cdc_created_lt_predicate"),
    b(SRC_SQL, "build_time_cdc_range_query"),
    b(SRC_SQL, "build_time_cdc_bucket_count_query"),
    b(SRC_SQL, "build_time_cdc_rowid_list_query"),
    b(SRC_SQL, "build_time_cdc_fetch_by_rowid_queries"),
    b(SRC_SQL, "build_time_cdc_range_estimate_query"),
    b(SRC_SQL, "build_time_cdc_change_probe_queries"),
    // Dictionary view names: DBA_/ALL_/USER_ prefix + fixed suffix.
    b(SRC_DICT, "qualified_name"),
    b(SRC_DICT, "prefix"),
    b(SRC_DICT, "suffix"),
    // Session init: one text per configured time zone.
    b(SRC_CONFIG, "session_init_statements"),
    b(SRC_CONFIG, "session_init_block"),
    // CDC purge.
    b(SRC_PURGE, "created_predicate"),
    b(SRC_PURGE, "created_select"),
    b(SRC_PURGE, "build_delete_batch_sql"),
    b(SRC_PURGE, "build_purge_count_sql"),
    b(SRC_PURGE, "build_partition_stats_sql"),
    b(SRC_PURGE, "build_partition_lock_sql"),
    b(SRC_PURGE, "build_partition_ddl"),
    // Time-mode CDC purge (tc-ops).
    b(SRC_PURGE, "build_time_delete_batch_sql"),
    b(SRC_PURGE, "build_time_purge_count_sql"),
    b(SRC_PURGE, "build_time_partition_stats_sql"),
    // dse-dq Oracle side.
    b(DQ_SQLGEN, "oracle_fqn"),
    b(DQ_SQLGEN, "decimal_oracle_fmt"),
    b(DQ_SQLGEN, "oracle_col_field_sql"),
    b(DQ_SQLGEN, "oracle_payload_sql"),
    bp(DQ_SQLGEN, "oracle_md5_u64_sql", &["payload_expr"]),
    bp(DQ_SQLGEN, "oracle_md5_u32_sql", &["payload_expr"]),
    b(DQ_SQLGEN, "oracle_segment_key"),
    b(DQ_SQLGEN, "oracle_segment_where_sql"),
    bp(DQ_SQLGEN, "bound_chunk", &["expr"]),
    b(DQ_SQLGEN, "oracle_count_sql"),
    b(DQ_SQLGEN, "oracle_segment_fingerprints_sql"),
    b(DQ_SQLGEN, "oracle_fetch_segment_sql"),
    b(DQ_SQLGEN, "oracle_cdc_buckets_sql"),
    bp(DQ_SQLGEN, "pending_cdc_queries", &["select", "fqn"]),
    b(DQ_SQLGEN, "oracle_pending_cdc_keys_sql"),
    b(DQ_SQLGEN, "oracle_pending_cdc_count_sql"),
    // dse-reconcile Oracle side. `KeyTable::oracle` holds quoted identifiers.
    b(RECON_SQL, "KeyTable::oracle"),
    bp(RECON_SQL, "oracle_digest_queries", &["table"]),
    bp(RECON_SQL, "oracle_key_queries", &["table"]),
    bp(RECON_SQL, "oracle_key_queries_limited", &["table"]),
    // dse-pipeline source: quoted CDC table, serial and op identifiers.
    b(PIPE_SOURCE, "cdc_target"),
    // Fixture builders (tests and harness crates; fixture rules apply).
    b("crates/dse-bench/src/cdc.rs", "ddl"),
    bp("crates/dse-pipeline/tests/e2e_it.rs", "sql", &["tpl"]),
];

/// Functions that forward SQL text to the `oracle` crate. Callers must pass
/// traceable SQL in the `sql_params` positions.
pub const SINKS: &[SqlFn] = &[
    bp(SRC_META, "query_wide", &["sql"]),
    bp(SRC_PLANNER, "fetch_index_boundaries", &["sql"]),
    bp(RECON_ORACLE, "rows", &["queries"]),
    bp(
        "crates/dse-source-oracle/tests/oracle_purge_it.rs",
        "count",
        &["sql"],
    ),
    // EXPLAIN PLAN cannot bind its statement; callers pass builder output.
    bp(
        "crates/dse-source-oracle/tests/time_capture_it.rs",
        "explain_plan",
        &["sql"],
    ),
];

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

/// Which client library and rule set a registry covers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Dialect {
    /// `oracle` crate: values must be binds; literal text is tokenized.
    Oracle,
    /// `mysql_async` against Doris (no useful server-side binds): values
    /// reach the text only through typed literal helpers or as integers.
    Doris,
    /// `sqlx` (PostgreSQL, SQLite): values are `.bind`ed; formatted text may
    /// carry only identifiers from the helpers.
    Sqlx,
}

pub struct Registry {
    pub dialect: Dialect,
    /// Manifest dependency that selects the crates to scan.
    pub dependency: &'static str,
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
    /// `(file, name, reason)`: functions that render one value as a complete,
    /// escaped SQL literal (quotes included). Doris only.
    pub literal_fns: &'static [(&'static str, &'static str, &'static str)],
    /// `(file, field path, reason)`: struct fields holding identifiers that
    /// were validated when the struct was built (e.g. `opts.database`).
    pub ident_fields: &'static [(&'static str, &'static str, &'static str)],
    /// `(file, function, cap constant)`: functions allowed to build IN lists
    /// or OR chains. The body must name the cap, whose value must not exceed
    /// `MAX_LIST_ITEMS`.
    /// Whether fixture code (tests, harness crates) is checked. Oracle: yes
    /// (literals there would still bloat the shared pool). Doris / sqlx: no;
    /// fixture SQL only carries test-generated names and values, and its call
    /// sites are still counted.
    pub check_fixtures: bool,
    pub list_caps: &'static [(&'static str, &'static str, &'static str)],
}

/// Largest IN list or OR chain any Doris statement may carry
/// (`dse_core::limits::MAX_SQL_LIST_ITEMS`).
pub const MAX_LIST_ITEMS: u64 = 256;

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
    pub fn is_literal_fn(&self, name: &str) -> bool {
        self.literal_fns.iter().any(|(_, n, _)| *n == name)
    }
    pub fn list_cap(&self, file: &str, name: &str) -> Option<&'static str> {
        self.list_caps
            .iter()
            .find(|(f, n, _)| *f == file && *n == name)
            .map(|(_, _, c)| *c)
    }
}

const SRC_SQL: &str = "crates/dse-source-oracle/src/sql.rs";

pub const REGISTRY: Registry = Registry {
    dialect: Dialect::Oracle,
    dependency: "oracle",
    literal_fns: &[],
    ident_fields: &[],
    list_caps: &[],
    check_fixtures: true,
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
const KR_SQL: &str = "crates/dse-dq/src/keyrecon/sql.rs";
const KR_ORACLE: &str = "crates/dse-dq/src/keyrecon/oracle.rs";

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
    b(SRC_SQL, "build_incremental_number_query"),
    b(SRC_SQL, "build_number_watermark_max_query"),
    bp(SRC_SQL, "build_sample_block_ntile_sql", &["key_expr"]),
    b(SRC_SQL, "build_index_ffs_ntile_sql"),
    b(SRC_SQL, "build_serial_minmax_query"),
    b(SRC_SQL, "build_serial_probe_query"),
    b(SRC_SQL, "build_change_probe_queries"),
    // Time capture mode (tc-reader).
    b(SRC_SQL, "format_time_cdc_select_list"),
    b(SRC_SQL, "time_cdc_range_predicate"),
    b(SRC_SQL, "time_cdc_bucket_expr"),
    b(SRC_SQL, "time_cdc_index_hint"),
    b(SRC_SQL, "ltz_utc_bound"),
    b(SRC_SQL, "time_cdc_max_expr"),
    b(SRC_SQL, "time_cdc_created_lt_predicate"),
    b(SRC_SQL, "build_time_cdc_range_query"),
    b(SRC_SQL, "build_time_cdc_probe_query"),
    b(SRC_SQL, "build_current_scn_query"),
    b(SRC_SQL, "build_time_cdc_bucket_count_query"),
    b(SRC_SQL, "build_time_cdc_bucket_digest_query"),
    b(SRC_SQL, "time_cdc_bucket_query"),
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
    b(DQ_SQLGEN, "oracle_col_field"),
    b(DQ_SQLGEN, "oracle_digest_sql"),
    b(DQ_SQLGEN, "oracle_payload_sql"),
    bp(DQ_SQLGEN, "oracle_md5_u64_sql", &["digest"]),
    bp(DQ_SQLGEN, "oracle_md5_u32_sql", &["digest"]),
    b(DQ_SQLGEN, "oracle_segment_key"),
    b(DQ_SQLGEN, "oracle_segment_where_sql"),
    bp(DQ_SQLGEN, "bound_chunk", &["expr"]),
    b(DQ_SQLGEN, "oracle_count_sql"),
    b(DQ_SQLGEN, "oracle_segment_fingerprints_sql"),
    b(DQ_SQLGEN, "oracle_fetch_segment_sql"),
    b(DQ_SQLGEN, "oracle_cdc_buckets_sql"),
    bp(DQ_SQLGEN, "pending_cdc_queries", &["select", "fqn"]),
    b(DQ_SQLGEN, "oracle_pending_cdc_key_probe_sql"),
    b(DQ_SQLGEN, "oracle_pending_cdc_count_sql"),
    // dse-reconcile Oracle side. `KeyTable::oracle` holds quoted identifiers.
    b(RECON_SQL, "KeyTable::oracle"),
    bp(RECON_SQL, "oracle_digest_queries", &["table"]),
    bp(RECON_SQL, "oracle_key_queries", &["table"]),
    bp(RECON_SQL, "oracle_key_queries_limited", &["table"]),
    // dse-dq key reconcile (keyrecon/sql.rs): PK-index range fingerprints, key fetch, lookup.
    b(KR_SQL, "oracle_index_hint"),
    b(KR_SQL, "oracle_probe_hint"),
    b(KR_SQL, "oracle_key_col_list"),
    b(KR_SQL, "oracle_range_pred"),
    b(KR_SQL, "oracle_key_fingerprint_sql"),
    b(KR_SQL, "oracle_key_fetch_sql"),
    b(KR_SQL, "oracle_key_lookup_sql"),
    // dse-pipeline source: quoted CDC table, serial and op identifiers.
    b(PIPE_SOURCE, "cdc_target"),
    // Fixture builders (tests and harness crates; fixture rules apply).
    b("crates/dse-bench/src/cdc.rs", "ddl"),
    bp("crates/dse-pipeline/tests/e2e_it.rs", "sql", &["tpl"]),
    // The previous LTZ form of a builder's statement (bounds as FROM_TZ(:n, 'UTC')), to prove
    // both forms select the same rows; callers pass builder output.
    bp(
        "crates/dse-source-oracle/tests/time_capture_it.rs",
        "ltz_previous_form",
        &["new_sql"],
    ),
];

/// Functions that forward SQL text to the `oracle` crate. Callers must pass
/// traceable SQL in the `sql_params` positions.
pub const SINKS: &[SqlFn] = &[
    bp(SRC_META, "query_wide", &["sql"]),
    bp(SRC_PLANNER, "fetch_index_boundaries", &["sql"]),
    // Callers pass build_incremental_query / build_incremental_number_query output.
    bp(
        "crates/dse-source-oracle/src/reader.rs",
        "incremental_rows_each",
        &["sql"],
    ),
    bp(RECON_ORACLE, "rows", &["queries"]),
    bp(KR_ORACLE, "token_rows", &["sql"]),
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

// ---- Doris (mysql_async) ----------------------------------------------------

pub const DORIS_REGISTRY: Registry = Registry {
    dialect: Dialect::Doris,
    dependency: "mysql_async",
    builders: DORIS_BUILDERS,
    sinks: DORIS_SINKS,
    ident_fns: DORIS_IDENT_FNS,
    placeholder_fns: &[],
    int_consts: &[],
    fixture_crates: FIXTURE_CRATES,
    sql_fields: DORIS_SQL_FIELDS,
    forwarders: DORIS_FORWARDERS,
    literal_fns: DORIS_LITERAL_FNS,
    ident_fields: DORIS_IDENT_FIELDS,
    list_caps: DORIS_LIST_CAPS,
    check_fixtures: false,
};

const SD_LIB: &str = "crates/dse-state-doris/src/lib.rs";
const SD_CONSOLE: &str = "crates/dse-state-doris/src/console.rs";
const SINK_LIB: &str = "crates/dse-sink-doris/src/lib.rs";
const SINK_SQL: &str = "crates/dse-sink-doris/src/sql.rs";
const SINK_DDL: &str = "crates/dse-sink-doris/src/ddl.rs";
const SINK_APPLY: &str = "crates/dse-sink-doris/src/apply.rs";
const SINK_SWAP: &str = "crates/dse-sink-doris/src/swap.rs";
const SINK_RENAME: &str = "crates/dse-sink-doris/src/rename.rs";
const SINK_LOG: &str = "crates/dse-sink-doris/src/log_sink.rs";
const PURGE_SQL: &str = "crates/dse-purge-doris/src/sql.rs";
const RECON_TIME: &str = "crates/dse-reconcile/src/time_mode.rs";
const CORE_SQL_LITERAL: &str = "crates/dse-core/src/sql_literal.rs";

/// Functions whose result is a validated (and usually backquoted) Doris
/// identifier.
pub const DORIS_IDENT_FNS: &[(&str, &str)] = &[
    (
        "quote_doris",
        "dse-reconcile sql.rs / time_mode.rs: validates, backquotes",
    ),
    (
        "quote_doris_ident",
        "dse-dq sqlgen.rs: validates, backquotes",
    ),
    ("doris_fqn", "dse-dq sqlgen.rs: two quote_doris_ident parts"),
    (
        "identifier",
        "dse-sink-doris sql.rs: rejects control characters, backquotes and doubles backquotes",
    ),
    ("qualified", "dse-sink-doris sql.rs: two `identifier` parts"),
    (
        "validate_ident",
        "dse-state-doris / dse-purge-doris: [A-Za-z_][A-Za-z0-9_]*, length-checked",
    ),
    (
        "quote_ident",
        "dse-purge-doris sql.rs: validate_ident, backquotes",
    ),
    (
        "format_table_ref",
        "dse-purge-doris sql.rs: two quote_ident parts",
    ),
];

/// Functions that render one value as a complete escaped Doris literal
/// (quotes included) or as a number / NULL.
pub const DORIS_LITERAL_FNS: &[(&str, &str, &str)] = &[
    (
        SD_LIB,
        "quote_sql_string",
        "escapes \\, ', \\n, \\r, \\0, \\x1a and single-quotes (also imported as `q`)",
    ),
    (SD_CONSOLE, "opt_q", "NULL or quote_sql_string"),
    (SD_CONSOLE, "opt_i", "NULL or an i64"),
    (SD_CONSOLE, "json_q", "quote_sql_string of serialized JSON"),
    (SD_CONSOLE, "opt_json_q", "NULL or json_q"),
    (SD_CONSOLE, "us", "i64 microseconds of a timestamp"),
    (SINK_DDL, "literal", "doubles ' and \\, single-quotes"),
    (SINK_SWAP, "literal", "doubles ' and \\, single-quotes"),
    (SINK_APPLY, "sql_string", "doubles ' and \\, single-quotes"),
    (
        SINK_SQL,
        "string_literal",
        "doubles ' and \\, single-quotes",
    ),
    (
        CORE_SQL_LITERAL,
        "property_literal",
        "dse_core::sql_literal: escapes \\ and \", double-quoted",
    ),
    (
        PURGE_SQL,
        "string_literal",
        "escape_sql_string, single-quoted",
    ),
    (
        PURGE_SQL,
        "prop_literal",
        "escape_prop_value, double-quoted (ALTER TABLE SET properties)",
    ),
    (
        PURGE_SQL,
        "as_sql",
        "KeyLiteral: built only by serial(i128) or text(&str) via string_literal",
    ),
    (
        CORE_SQL_LITERAL,
        "string_literal",
        "dse_core::sql_literal: escape_string, single-quoted",
    ),
    (
        CORE_SQL_LITERAL,
        "datetime_literal",
        "dse_core::sql_literal: chrono NaiveDateTime, digits and -: . only",
    ),
    (
        CORE_SQL_LITERAL,
        "date_literal",
        "dse_core::sql_literal: chrono NaiveDate, digits and - only",
    ),
    (
        KR_SQL,
        "doris_key_literal",
        "KeyVal: an i64, or dse_core::sql_literal::string_literal",
    ),
    (
        PURGE_SQL,
        "format_cutoff_literal",
        "typed cutoff: quoted chrono-formatted timestamp or date, or an integer serial",
    ),
];

/// Struct fields holding identifiers validated when the struct is built.
pub const DORIS_IDENT_FIELDS: &[(&str, &str, &str)] = &[
    (
        SD_LIB,
        "opts.database",
        "DorisMetaOptions::validate runs in every constructor",
    ),
    (
        SD_LIB,
        "opts.checkpoint_table",
        "DorisMetaOptions::validate",
    ),
    (SD_LIB, "opts.config_table", "DorisMetaOptions::validate"),
    (
        SD_LIB,
        "opts.config_meta_table",
        "DorisMetaOptions::validate",
    ),
    (
        SD_LIB,
        "opts.blob_chunk_table",
        "DorisMetaOptions::validate",
    ),
    (
        SD_LIB,
        "self.database",
        "DorisMetaOptions methods run after validate",
    ),
    (
        SD_LIB,
        "self.checkpoint_table",
        "DorisMetaOptions::validate",
    ),
    (SD_LIB, "self.config_table", "DorisMetaOptions::validate"),
    (
        SD_LIB,
        "self.config_meta_table",
        "DorisMetaOptions::validate",
    ),
    (
        SD_LIB,
        "self.blob_chunk_table",
        "DorisMetaOptions::validate",
    ),
    (
        SD_CONSOLE,
        "opts.database",
        "DorisMetaOptions::validate in DorisConsoleStores::new",
    ),
    (
        SD_CONSOLE,
        "self.database",
        "Db.database copied from validated options",
    ),
    (
        RECON_SQL,
        "self.table",
        "KeyTable::doris / ::oracle: quote_doris or quote_oracle parts",
    ),
    (
        RECON_SQL,
        "self.serial",
        "KeyTable: quote_doris / quote_oracle",
    ),
    (RECON_SQL, "self.op", "KeyTable: quote_doris / quote_oracle"),
    (
        RECON_TIME,
        "self.table",
        "DorisTimeSqlSpec::from_binding: two quote_doris parts",
    ),
    (
        RECON_TIME,
        "self.cdc_date",
        "DorisTimeSqlSpec::from_binding: quote_doris",
    ),
    (
        RECON_TIME,
        "self.created_at",
        "DorisTimeSqlSpec::from_binding: quote_doris",
    ),
    (
        RECON_TIME,
        "self.rowid_col",
        "DorisTimeSqlSpec::from_binding: quote_doris",
    ),
    (
        RECON_TIME,
        "self.epoch_col",
        "DorisTimeSqlSpec::from_binding: quote_doris",
    ),
];

pub const DORIS_BUILDERS: &[SqlFn] = &[
    // dse-state-doris
    b(SD_LIB, "checkpoint_table_ddl"),
    b(SD_LIB, "config_table_ddl"),
    b(SD_LIB, "config_meta_table_ddl"),
    b(SD_LIB, "blob_chunk_table_ddl"),
    bp(SD_LIB, "blob_chunk_insert_sql", &["db", "chunk_table"]),
    b(SD_LIB, "checkpoint_insert_header"),
    b(SD_LIB, "checkpoint_row_tuple"),
    b(SD_LIB, "checkpoint_insert_raw_sql"),
    b(SD_LIB, "checkpoint_insert_sql"),
    b(SD_LIB, "build_multi_row_inserts"),
    b(SD_CONSOLE, "console_table_ddls"),
    b(SD_CONSOLE, "props"),
    b(SD_CONSOLE, "rowstore_props"),
    bp(SD_CONSOLE, "Db::t", &["table"]),
    // dse-sink-doris
    b(SINK_SQL, "sql"),
    b(SINK_SQL, "definition"),
    b(SINK_SQL, "cast_payload"),
    b(SINK_DDL, "properties"),
    b(SINK_DDL, "buckets"),
    b(SINK_DDL, "defs"),
    b(SINK_DDL, "log_sql"),
    b(SINK_DDL, "raw_sql"),
    b(SINK_DDL, "raw_v_sql"),
    b(SINK_APPLY, "TableBinding::log"),
    b(SINK_APPLY, "TableBinding::raw"),
    b(SINK_APPLY, "TableBinding::meta"),
    b(SINK_APPLY, "log_filter"),
    b(SINK_APPLY, "src_alias"),
    bp(SINK_APPLY, "pick", &["p", "aliases"]),
    bp(SINK_APPLY, "dedup", &["alias", "extra"]),
    bp(SINK_APPLY, "bucket_pred", &["keys"]),
    bp(SINK_APPLY, "qualify", &["p", "aliases"]),
    b(SINK_APPLY, "carried"),
    b(SINK_APPLY, "doris_type"),
    b(SINK_APPLY, "count_sql"),
    b(SINK_APPLY, "apply_sql"),
    b(SINK_SWAP, "prepare_shadow_sql"),
    b(SINK_SWAP, "ShadowLayout::relayout_sql"),
    b(SINK_SWAP, "swap_sql"),
    b(SINK_SWAP, "comment_sql"),
    b(SINK_SWAP, "count_live_sql"),
    b(SINK_SWAP, "shadow_name"),
    bp(SINK_RENAME, "rename_sql", &["table"]),
    bp(SINK_RENAME, "comment_sql", &["table"]),
    bp(SINK_RENAME, "add_column_sql", &["table"]),
    b(SINK_LOG, "col"),
    b(SINK_LOG, "max_batch_id_sql"),
    b(SINK_LOG, "max_serial_sql"),
    b(SINK_LOG, "batch_ids_since_sql"),
    b(SINK_LOG, "log_rowids_in_range_sql"),
    b(SINK_LOG, "log_range_stats_sql"),
    b(SINK_SWAP, "archived_backups_sql"),
    // dse-purge-doris
    b(PURGE_SQL, "build_show_partitions_sql"),
    b(PURGE_SQL, "build_show_create_table_sql"),
    b(PURGE_SQL, "build_alter_dynamic_partition_sql"),
    b(PURGE_SQL, "build_drop_partition_sql"),
    b(PURGE_SQL, "build_truncate_partition_sql"),
    b(PURGE_SQL, "build_count_before_cutoff_sql"),
    b(PURGE_SQL, "build_first_unapplied_log_sql"),
    b(PURGE_SQL, "build_next_delete_batch_sql"),
    b(PURGE_SQL, "build_next_delete_batch_scoped_sql"),
    b(PURGE_SQL, "build_delete_batch_sql"),
    b(PURGE_SQL, "build_delete_batch_scoped_sql"),
    b(PURGE_SQL, "build_count_batch_sql"),
    b(PURGE_SQL, "build_count_batch_scoped_sql"),
    b(PURGE_SQL, "build_modify_table_comment_sql"),
    b(PURGE_SQL, "build_drop_table_sql"),
    b(PURGE_SQL, "build_list_tables_sql"),
    b(PURGE_SQL, "scope_predicate"),
    b(PURGE_SQL, "delete_scope_predicate"),
    // dse-reconcile
    b(RECON_SQL, "KeyTable::doris"),
    b(RECON_SQL, "range_pred"),
    b(RECON_SQL, "extra"),
    b(RECON_SQL, "doris_digest_batch_sql"),
    b(RECON_SQL, "doris_digest_queries"),
    b(RECON_SQL, "doris_keys_sql"),
    b(RECON_SQL, "doris_key_queries"),
    b(RECON_TIME, "where_clause"),
    b(RECON_TIME, "bucket_count_sql"),
    b(RECON_TIME, "rowids_sql"),
    // dse-dq Doris side
    b(DQ_SQLGEN, "doris_col_field_sql"),
    b(DQ_SQLGEN, "doris_payload_sql"),
    bp(DQ_SQLGEN, "doris_md5_u64_sql", &["payload_expr"]),
    bp(DQ_SQLGEN, "doris_md5_u32_sql", &["payload_expr"]),
    b(DQ_SQLGEN, "doris_segment_key"),
    b(DQ_SQLGEN, "doris_segment_id_from_key_sql"),
    b(DQ_SQLGEN, "doris_segment_where_sql"),
    bp(DQ_SQLGEN, "case_expr_i64", &["expr"]),
    bp(DQ_SQLGEN, "case_expr_u64", &["expr"]),
    bp(DQ_SQLGEN, "chunk_where_i64", &["expr"]),
    bp(DQ_SQLGEN, "chunk_where_u64", &["expr"]),
    b(DQ_SQLGEN, "doris_raw_count_sql"),
    b(DQ_SQLGEN, "doris_max_serial_sql"),
    b(DQ_SQLGEN, "doris_segment_fingerprints_sql"),
    b(DQ_SQLGEN, "doris_fetch_segment_sql"),
    b(DQ_SQLGEN, "doris_log_buckets_sql"),
    // dse-dq key reconcile Doris side
    b(KR_SQL, "doris_is_deleted"),
    b(KR_SQL, "doris_range_where"),
    b(KR_SQL, "doris_live_count_sql"),
    b(KR_SQL, "doris_boundaries_sql"),
    b(KR_SQL, "doris_key_fingerprint_sql"),
    b(KR_SQL, "doris_key_fetch_sql"),
    b(KR_SQL, "doris_raw_columns_sql"),
    b(KR_SQL, "doris_soft_delete_sql"),
];

/// Wrappers that forward SQL text to `mysql_async`; callers pass traceable
/// SQL in the `sql_params` positions.
pub const DORIS_SINKS: &[SqlFn] = &[
    bp(SD_LIB, "query_drop", &["sql"]),
    bp(SD_LIB, "exec_first_two_strings", &["sql"]),
    bp(SD_LIB, "exec_first_string", &["sql"]),
    bp(SD_LIB, "exec_blob_chunks", &["sql"]),
    bp(SD_LIB, "exec_three_strings", &["sql"]),
    // Identifier arguments: callers pass validated option fields.
    bp(SD_LIB, "ensure_store_row_column", &["db", "table"]),
    bp(SD_CONSOLE, "next_id", &["table"]),
    // Statement tails (WHERE / ORDER BY / LIMIT) built by the callers.
    bp(SD_CONSOLE, "hashes", &["filter"]),
    bp(SD_CONSOLE, "select", &["filter"]),
    bp(SD_CONSOLE, "rows", &["sql"]),
    bp(SD_CONSOLE, "exec", &["sql"]),
    bp(SD_CONSOLE, "scalar_i64", &["sql"]),
    bp(SD_CONSOLE, "exec_first_session", &["sql"]),
    bp(SD_CONSOLE, "exec_first_token_by_id", &["sql"]),
    bp(SD_CONSOLE, "exec_first_token_by_hash", &["sql"]),
    bp(SD_CONSOLE, "exec_first_approval", &["sql"]),
    bp(SINK_LIB, "query", &["sql"]),
    bp(SINK_APPLY, "query_count", &["sql"]),
    bp(SINK_APPLY, "exec_apply", &["sql"]),
    bp(SINK_SWAP, "first_u64", &["sql"]),
    bp(SINK_SWAP, "exec", &["sql"]),
    bp(SINK_LOG, "first_u64", &["sql"]),
];
pub const DORIS_SQL_FIELDS: &[(&str, &str, &str)] = &[(
    RECON_SQL,
    "filter",
    "KeyTable::doris: quote_doris(epoch column) = i64 epoch",
)];
pub const DORIS_FORWARDERS: &[(&str, &str, &str)] = &[];

/// IN-list and OR-chain builders with the cap they chunk by.
pub const DORIS_LIST_CAPS: &[(&str, &str, &str)] = &[
    (RECON_SQL, "doris_keys_sql", "DORIS_KEY_RANGES_PER_QUERY"),
    (KR_SQL, "doris_soft_delete_sql", "SOFT_DELETE_BATCH"),
    (SD_CONSOLE, "delete_hashes", "DELETE_CHUNK"),
    (SD_LIB, "get_many", "CONFIG_GET_MANY_MAX"),
    // Fixtures (crates/dse-sqllint/tests/fixtures).
    (
        "crates/dse-fixture/src/good_doris.rs",
        "chunked_in_list",
        "IDS_PER_STATEMENT",
    ),
    (
        "crates/dse-fixture/src/bad_doris.rs",
        "cap_too_large",
        "BIG_CAP",
    ),
];

// ---- sqlx (PostgreSQL, SQLite) ---------------------------------------------

pub const SQLX_REGISTRY: Registry = Registry {
    dialect: Dialect::Sqlx,
    dependency: "sqlx",
    builders: SQLX_BUILDERS,
    sinks: SQLX_SINKS,
    ident_fns: SQLX_IDENT_FNS,
    placeholder_fns: &[],
    int_consts: &[],
    fixture_crates: FIXTURE_CRATES,
    sql_fields: &[],
    forwarders: &[],
    literal_fns: &[],
    ident_fields: &[],
    list_caps: SQLX_LIST_CAPS,
    check_fixtures: false,
};

/// Functions whose result is a validated PostgreSQL / SQLite identifier.
pub const SQLX_IDENT_FNS: &[(&str, &str)] = &[(
    "validate_pg_schema",
    "dse-server / dse-worker stores.rs: [A-Za-z_][A-Za-z0-9_]*, at most 63 bytes",
)];

/// Functions with identifier arguments that reach sqlx SQL text.
pub const SQLX_SINKS: &[SqlFn] = &[bp(
    "crates/dse-server/src/stores.rs",
    "ensure_pg_schema",
    &["schema"],
)];
pub const SQLX_BUILDERS: &[SqlFn] = &[];
pub const SQLX_LIST_CAPS: &[(&str, &str, &str)] = &[];

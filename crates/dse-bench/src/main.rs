//! `dse-bench`: measure Oracle read and Doris Stream Load throughput.
//!
//! Needs Oracle Instant Client, so on macOS run it inside the Linux test
//! container (see crates/dse-bench/README.md). Prints a markdown table.

use clap::{Parser, ValueEnum};
use dse_bench::cdc::{CdcBenchConfig, probe_markdown, run_cdc_probe, run_many_tables};
use dse_bench::{
    BenchConfig, DorisTarget, OracleTarget, markdown_table, parse_counts, parse_formats, run,
};
use dse_core::meta_columns::{MetaColumn, MetaColumnNames};
use std::time::Duration;

#[derive(Clone, Copy, Debug, ValueEnum)]
enum Mode {
    /// Oracle snapshot read + Doris Stream Load throughput.
    Read,
    /// N CDC tables with a mixed I/U/D workload; pull and log-write lag per table.
    ManyTables,
    /// Cost of the UNION ALL MAX(SERIAL_ID) change probe as table count grows.
    CdcProbe,
}

#[derive(Parser, Debug)]
#[command(
    name = "dse-bench",
    about = "Oracle source read and Doris Stream Load throughput"
)]
struct Args {
    #[arg(long, value_enum, default_value = "read")]
    mode: Mode,

    /// many-tables: CDC tables to create (cap 5,000).
    #[arg(long, default_value_t = 50)]
    tables: usize,
    /// many-tables: workload seconds.
    #[arg(long, default_value_t = 30)]
    duration_secs: u64,
    /// many-tables: total operations per second.
    #[arg(long, default_value_t = 100)]
    ops_per_sec: u32,
    /// many-tables: writer connections (also used for parallel DDL).
    #[arg(long, default_value_t = 4)]
    writers: usize,
    /// many-tables: insert,update,delete weights.
    #[arg(long, default_value = "50,35,15")]
    mix: String,
    /// many-tables: concurrent table pulls per poll round.
    #[arg(long, default_value_t = 8)]
    pollers: usize,
    /// many-tables: poll interval in milliseconds.
    #[arg(long, default_value_t = 1000)]
    poll_ms: u64,
    /// many-tables: per-table lag rows to print (worst p99 first).
    #[arg(long, default_value_t = 10)]
    per_table_rows: usize,
    /// many-tables: physical metadata column names, e.g. serial_id=chg_serial (repeatable).
    #[arg(long = "meta-name")]
    meta_names: Vec<String>,
    /// cdc-probe: table counts.
    #[arg(long, default_value = "10,50,200")]
    probe_counts: String,
    /// cdc-probe: UNION ALL group sizes.
    #[arg(long, default_value = "50,200")]
    probe_groups: String,
    /// cdc-probe: repetitions per point.
    #[arg(long, default_value_t = 20)]
    probe_repeats: usize,

    /// Rows to generate in the throwaway Oracle table.
    #[arg(long, default_value_t = 200_000)]
    rows: u64,
    /// Reader counts to try on ROWID chunks.
    #[arg(long, default_value = "1,2,4")]
    readers: String,
    /// Rows per Arrow batch.
    #[arg(long, default_value_t = 5_000)]
    batch_size: usize,
    /// Oracle fetch array size (also used as prefetch rows).
    #[arg(long, default_value_t = 5_000)]
    fetch_array_size: u32,
    /// Rows per Stream Load request.
    #[arg(long, default_value_t = 50_000)]
    load_rows: usize,
    /// Concurrent Stream Loads to try.
    #[arg(long, default_value = "1,4")]
    load_concurrency: String,
    /// Stream Load formats: csv, csv-zstd, json.
    #[arg(long, default_value = "csv,csv-zstd,json")]
    formats: String,
    /// Skip the Doris part.
    #[arg(long)]
    no_doris: bool,
    /// Allow more than 5,000,000 rows.
    #[arg(long)]
    allow_large: bool,
    /// Keep the generated Oracle table and Doris database.
    #[arg(long)]
    keep: bool,

    #[arg(long, env = "DSE_ORACLE_DSN")]
    oracle_dsn: String,
    #[arg(long, env = "DSE_ORACLE_OWNER")]
    oracle_owner: String,
    #[arg(long, env = "DSE_ORACLE_OWNER_PASSWORD", hide_env_values = true)]
    oracle_owner_password: String,
    #[arg(long, env = "DSE_ORACLE_USER")]
    oracle_reader: String,
    #[arg(long, env = "DSE_ORACLE_PASSWORD", hide_env_values = true)]
    oracle_reader_password: String,
    #[arg(long, env = "DSE_ORACLE_TIMEZONE", default_value = "Asia/Taipei")]
    oracle_timezone: String,

    #[arg(long, env = "DSE_DORIS_MYSQL_HOST", default_value = "127.0.0.1")]
    doris_host: String,
    #[arg(long, env = "DSE_DORIS_MYSQL_PORT", default_value_t = 9030)]
    doris_port: u16,
    #[arg(long, env = "DSE_DORIS_USER", default_value = "root")]
    doris_user: String,
    #[arg(
        long,
        env = "DSE_DORIS_PASSWORD",
        default_value = "",
        hide_env_values = true
    )]
    doris_password: String,
}

fn meta_names(pairs: &[String]) -> dse_core::Result<MetaColumnNames> {
    let mut overrides = Vec::new();
    for p in pairs {
        let (k, v) = p.split_once('=').ok_or_else(|| {
            dse_core::Error::InvalidInput(format!("--meta-name expects key=name, got {p}"))
        })?;
        let col = MetaColumn::from_key(k.trim()).ok_or_else(|| {
            dse_core::Error::InvalidInput(format!("unknown metadata column key {k}"))
        })?;
        overrides.push((col, v.trim().to_string()));
    }
    MetaColumnNames::with_overrides(overrides)
}

fn fail(code: i32, e: impl std::fmt::Display) -> ! {
    eprintln!("error: {e}");
    std::process::exit(code)
}

#[tokio::main]
async fn main() {
    let a = Args::parse();
    let oracle = OracleTarget {
        dsn: a.oracle_dsn.clone(),
        owner: a.oracle_owner.clone(),
        owner_password: a.oracle_owner_password.clone(),
        reader: a.oracle_reader.clone(),
        reader_password: a.oracle_reader_password.clone(),
        timezone: a.oracle_timezone.clone(),
    };
    let doris = (!a.no_doris).then_some(DorisTarget {
        host: a.doris_host.clone(),
        port: a.doris_port,
        user: a.doris_user.clone(),
        password: a.doris_password.clone(),
    });
    match a.mode {
        Mode::Read => run_read(&a, &oracle, doris.as_ref()).await,
        Mode::ManyTables | Mode::CdcProbe => {
            let cfg = (|| -> dse_core::Result<CdcBenchConfig> {
                let mix = parse_counts(&a.mix)?;
                if mix.len() != 3 {
                    return Err(dse_core::Error::InvalidInput(
                        "--mix needs 3 weights".into(),
                    ));
                }
                Ok(CdcBenchConfig {
                    tables: a.tables,
                    duration: Duration::from_secs(a.duration_secs),
                    ops_per_sec: a.ops_per_sec,
                    writers: a.writers,
                    mix: [mix[0] as u32, mix[1] as u32, mix[2] as u32],
                    pollers: a.pollers,
                    poll_interval: Duration::from_millis(a.poll_ms),
                    per_table_rows: a.per_table_rows,
                    probe_counts: parse_counts(&a.probe_counts)?,
                    probe_groups: parse_counts(&a.probe_groups)?,
                    probe_repeats: a.probe_repeats,
                    meta_names: meta_names(&a.meta_names)?,
                    keep_objects: a.keep,
                    ..CdcBenchConfig::default()
                })
            })()
            .unwrap_or_else(|e| fail(2, e));
            if matches!(a.mode, Mode::ManyTables) {
                match run_many_tables(&oracle, doris.as_ref(), &cfg).await {
                    Ok(r) => print!("{}", r.markdown(cfg.per_table_rows)),
                    Err(e) => fail(1, e),
                }
            } else {
                match run_cdc_probe(&oracle, &cfg).await {
                    Ok((setup, m)) => print!("{}", probe_markdown(setup, &m)),
                    Err(e) => fail(1, e),
                }
            }
        }
    }
}

async fn run_read(a: &Args, oracle: &OracleTarget, doris: Option<&DorisTarget>) {
    let cfg = (|| -> dse_core::Result<BenchConfig> {
        Ok(BenchConfig {
            rows: a.rows,
            readers: parse_counts(&a.readers)?,
            batch_size: a.batch_size,
            fetch_array_size: a.fetch_array_size,
            load_rows: a.load_rows,
            load_concurrency: parse_counts(&a.load_concurrency)?,
            formats: parse_formats(&a.formats)?,
            allow_large: a.allow_large,
            keep_objects: a.keep,
        })
    })()
    .unwrap_or_else(|e| fail(2, e));
    match run(oracle, doris, &cfg).await {
        Ok(m) => print!("{}", markdown_table(&m)),
        Err(e) => fail(1, e),
    }
}

//! `dse-bench`: measure Oracle read and Doris Stream Load throughput.
//!
//! Needs Oracle Instant Client, so on macOS run it inside the Linux test
//! container (see crates/dse-bench/README.md). Prints a markdown table.

use clap::Parser;
use dse_bench::{
    BenchConfig, DorisTarget, OracleTarget, markdown_table, parse_counts, parse_formats, run,
};

#[derive(Parser, Debug)]
#[command(
    name = "dse-bench",
    about = "Oracle source read and Doris Stream Load throughput"
)]
struct Args {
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

#[tokio::main]
async fn main() {
    let a = Args::parse();
    let cfg = match (|| -> dse_core::Result<BenchConfig> {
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
    })() {
        Ok(c) => c,
        Err(e) => {
            eprintln!("error: {e}");
            std::process::exit(2);
        }
    };
    let oracle = OracleTarget {
        dsn: a.oracle_dsn,
        owner: a.oracle_owner,
        owner_password: a.oracle_owner_password,
        reader: a.oracle_reader,
        reader_password: a.oracle_reader_password,
        timezone: a.oracle_timezone,
    };
    let doris = (!a.no_doris).then_some(DorisTarget {
        host: a.doris_host,
        port: a.doris_port,
        user: a.doris_user,
        password: a.doris_password,
    });
    match run(&oracle, doris.as_ref(), &cfg).await {
        Ok(m) => print!("{}", markdown_table(&m)),
        Err(e) => {
            eprintln!("error: {e}");
            std::process::exit(1);
        }
    }
}

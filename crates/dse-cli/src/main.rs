//! `dse` CLI binary entrypoint.

use std::io;

#[tokio::main]
async fn main() {
    #[allow(deprecated)]
    let _ = rustls::crypto::ring::default_provider().install_default();

    let env_token = std::env::var("DSE_TOKEN").ok();
    let mut stdout = io::stdout();
    let mut stderr = io::stderr();
    let code = dse_cli::run_with_args(
        std::env::args_os(),
        env_token.as_deref(),
        &mut stdout,
        &mut stderr,
    )
    .await;
    std::process::exit(code);
}

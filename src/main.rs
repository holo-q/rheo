//! `rheod` entry point. Hand-rolled CLI parsing — no clap dependency for v1.
//!
//! Flags:
//!   --socket <path>   override Unix socket (default $RHEOD_SOCK or
//!                     $XDG_RUNTIME_DIR/rheod.sock)
//!   --db <path>       override sqlite path (default
//!                     $HOME/Workspace/.data/router/rheo.db)
//!   --config <path>   override routes.toml (default
//!                     $HOME/Workspace/Config/router/routes.toml; missing OK)
//!   --help / -h       usage

mod admission;
mod config;
mod events;
mod jobs;
mod lane;
mod quota;
mod route;
mod server;
mod store;
mod ts;

use std::path::PathBuf;
use std::time::Duration;

use crate::admission::Admission;
use crate::config::RouterConfig;
use crate::server::{default_socket_path, serve};
use crate::store::Store;

#[tokio::main(flavor = "multi_thread")]
async fn main() -> anyhow::Result<()> {
    init_tracing();

    let args: Vec<String> = std::env::args().collect();
    let mut socket: Option<PathBuf> = None;
    let mut db: Option<PathBuf> = None;
    let mut cfg_path: Option<PathBuf> = None;
    let mut iter = args.iter().skip(1);
    while let Some(a) = iter.next() {
        match a.as_str() {
            "--help" | "-h" => {
                print_usage();
                return Ok(());
            }
            "--socket" => {
                if let Some(v) = iter.next() { socket = Some(PathBuf::from(v)); }
            }
            "--db" => {
                if let Some(v) = iter.next() { db = Some(PathBuf::from(v)); }
            }
            "--config" => {
                if let Some(v) = iter.next() { cfg_path = Some(PathBuf::from(v)); }
            }
            other => {
                eprintln!("rheod: unknown argument: {other}");
                print_usage();
                std::process::exit(2);
            }
        }
    }

    let socket = socket.unwrap_or_else(default_socket_path);
    let db = db.unwrap_or_else(Store::default_path);
    let cfg = RouterConfig::load_or_default(cfg_path.as_deref());
    tracing::info!(?socket, ?db, "rheod starting");

    let store = Store::open(&db).await?;

    // EMA seed — only if the table is empty. cargo.tsv is the spaceship
    // cargo-gate trace mirror; on cold start we bootstrap from it so the
    // first few real builds don't run with a totally cold key cache.
    match store.count_estimates().await {
        Ok(0) => {
            let tsv = std::env::var_os("HOME")
                .map(PathBuf::from)
                .unwrap_or_else(|| PathBuf::from("."))
                .join("Workspace/.data/build-admission/cargo.tsv");
            match store.import_history(&tsv, "cargo").await {
                Ok(n) => tracing::info!(seeded = n, "rheo: EMA seeded from cargo.tsv"),
                Err(e) => tracing::warn!(error = %e, "rheo: EMA seed failed (non-fatal)"),
            }
        }
        Ok(n) => tracing::info!(estimates = n, "rheo: EMA cache warm"),
        Err(e) => tracing::warn!(error = %e, "rheo: EMA count failed"),
    }

    let admission = Admission::new(cfg, store);

    match admission.recover_topology().await {
        Ok(n) if n > 0 => tracing::info!(nodes = n, "rheo: restored work topology"),
        Ok(_) => {}
        Err(e) => tracing::warn!(error = %e, "rheo: topology recovery failed"),
    }

    // Stale-lease recovery. Live holders are reconstructed into lane/quota
    // pressure; dead or PID-reused holders are dropped.
    match admission.recover_stale_leases().await {
        Ok(n) if n > 0 => tracing::info!(dropped = n, "rheo: cleared stale leases"),
        Ok(_) => {}
        Err(e) => tracing::warn!(error = %e, "rheo: stale-lease recovery failed"),
    }

    let reaper = admission.clone();
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(5));
        loop {
            interval.tick().await;
            match reaper.reap_dead_holders().await {
                Ok(n) if n > 0 => tracing::info!(reaped = n, "rheo: reaped dead lease holders"),
                Ok(_) => {}
                Err(e) => tracing::warn!(error = %e, "rheo: dead-holder reap failed"),
            }
        }
    });

    // SIGTERM / SIGINT → graceful exit. The on-disk socket is removed by the
    // server's bind sequence on the next start; any in-flight leases survive
    // because cargo's own build-dir lock preserves correctness.
    let socket_path = socket.clone();
    tokio::select! {
        result = serve(&socket, admission.clone()) => result?,
        _ = shutdown_signal() => {
            tracing::info!("rheod shutting down");
            tokio::fs::remove_file(&socket_path).await.ok();
        }
    }
    Ok(())
}

async fn shutdown_signal() {
    use tokio::signal::unix::{signal, SignalKind};
    let mut sigterm = signal(SignalKind::terminate()).expect("install SIGTERM handler");
    let mut sigint = signal(SignalKind::interrupt()).expect("install SIGINT handler");
    tokio::select! {
        _ = sigterm.recv() => {}
        _ = sigint.recv() => {}
    }
}

fn init_tracing() {
    use tracing_subscriber::{fmt, EnvFilter};
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info,rheo=debug"));
    let _ = fmt().with_env_filter(filter).with_target(true).try_init();
}

fn print_usage() {
    eprintln!(
        "rheod — generic job-router daemon\n\
         \n\
         USAGE:\n    \
             rheod [--socket PATH] [--db PATH] [--config PATH]\n\
         \n\
         FLAGS:\n    \
             --socket PATH   Unix socket path (default $RHEOD_SOCK or $XDG_RUNTIME_DIR/rheod.sock)\n    \
             --db PATH       sqlite db (default $HOME/Workspace/.data/router/rheo.db)\n    \
             --config PATH   routes.toml override\n    \
             -h, --help      show this help"
    );
}

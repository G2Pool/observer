#![forbid(unsafe_code)]

mod api;
mod cache;
mod client;
mod db;
mod html;
mod http;
mod indexer;
mod listener;

use clap::Parser;
use client::PoolClient;
use log::{LevelFilter, Log, Metadata, Record};
use std::{
    future::IntoFuture,
    io::{self, Write},
    net::SocketAddr,
    path::PathBuf,
    sync::Arc,
    time::Duration,
};
use tokio::sync::watch;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

#[derive(Parser)]
#[command(version, about)]
struct Args {
    /// G2Pool read-only Pool API base URL
    #[arg(long, value_name = "URL", default_value = "http://127.0.0.1:3419")]
    pool_api: String,
    /// Directory for observer.sqlite
    #[arg(long, value_name = "DIR", default_value_os_t = default_data_dir())]
    data_dir: PathBuf,
    /// Explorer and API listen address
    #[arg(long, value_name = "IP:PORT", default_value = "127.0.0.1:8080")]
    http_listen: SocketAddr,
}

fn default_data_dir() -> PathBuf {
    directories::ProjectDirs::from("org", "G2Pool", "g2pool-observer")
        .map(|dirs| dirs.data_local_dir().to_owned())
        .unwrap_or_else(|| ".g2pool-observer".into())
}

struct StderrLogger {
    directives: Vec<(String, LevelFilter)>,
}

impl StderrLogger {
    fn install() -> Result<()> {
        let input = std::env::var("RUST_LOG").unwrap_or_default();
        let directives = |input: &str| {
            input
                .split(',')
                .filter_map(|entry| {
                    let entry = entry.trim();
                    let (target, level) = entry.split_once('=').unwrap_or(("", entry));
                    level
                        .parse()
                        .ok()
                        .map(|level| (target.trim().to_owned(), level))
                })
                .collect::<Vec<_>>()
        };
        let mut levels = directives(&input);
        if levels.is_empty() {
            levels = directives("g2pool_observer=info,warn");
        }
        let max = levels
            .iter()
            .map(|(_, level)| *level)
            .max()
            .unwrap_or(LevelFilter::Warn)
            .max(if levels.iter().any(|(target, _)| target.is_empty()) {
                LevelFilter::Off
            } else {
                LevelFilter::Warn
            });
        log::set_boxed_logger(Box::new(Self { directives: levels }))?;
        log::set_max_level(max);
        Ok(())
    }

    fn level(&self, target: &str) -> LevelFilter {
        self.directives
            .iter()
            .filter(|(prefix, _)| {
                prefix.is_empty()
                    || target == prefix
                    || target
                        .strip_prefix(prefix.as_str())
                        .is_some_and(|rest| rest.starts_with("::"))
            })
            .max_by_key(|(prefix, _)| prefix.len())
            .map_or(LevelFilter::Warn, |(_, level)| *level)
    }
}

impl Log for StderrLogger {
    fn enabled(&self, meta: &Metadata<'_>) -> bool {
        meta.level() <= self.level(meta.target())
    }

    fn log(&self, record: &Record<'_>) {
        if self.enabled(record.metadata()) {
            let _ = writeln!(
                io::stderr().lock(),
                "{:<5} {}: {}",
                record.level(),
                record.target(),
                record.args()
            );
        }
    }

    fn flush(&self) {}
}

fn main() -> std::process::ExitCode {
    match run(Args::parse()) {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("g2pool-observer: {error}");
            std::process::ExitCode::FAILURE
        }
    }
}

fn initial_snapshot(conn: &rusqlite::Connection) -> rusqlite::Result<api::Snapshot> {
    let archive = db::archive_metadata(conn)?;
    let mut snapshot = api::Snapshot::read(
        conn,
        0,
        api::Health {
            last_poll_at: archive.last_poll_at,
            ..api::Health::default()
        },
        api::Pool {
            name: archive.pool_name,
            pool_id: archive.pool_id,
            network: archive.network,
            grin_height: archive.native_head_height,
            grin_hash: archive.native_head_hash,
            ..api::Pool::default()
        },
        api::Window::default(),
    )?;
    snapshot.pool.grin_difficulty = snapshot.shares.main.first().map(|tip| tip.grin_difficulty);
    db::populate_diagnostics(conn, &mut snapshot.diagnostics)?;
    Ok(snapshot)
}

fn run(args: Args) -> Result<()> {
    let client = args
        .pool_api
        .parse::<PoolClient>()
        .map_err(|error| io::Error::new(error.kind(), format!("invalid --pool-api: {error}")))?;
    StderrLogger::install()?;
    std::fs::create_dir_all(&args.data_dir)?;
    let archive = args.data_dir.join("observer.sqlite");
    let conn = db::open(&archive)?;
    let site = Arc::new(cache::Site::new(initial_snapshot(&conn)?)?);
    let (signal, shutdown) = watch::channel(false);
    let signal_handler = signal.clone();
    ctrlc::set_handler(move || {
        signal_handler.send_replace(true);
    })?;

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()?;
    let result = runtime.block_on(async {
        let listener = tokio::net::TcpListener::bind(args.http_listen).await?;
        log::info!("HTTP listening on {}", listener.local_addr()?);
        let server = axum::serve(
            listener::CappedListener::new(listener),
            http::router(archive, site.clone()),
        )
        .with_graceful_shutdown(wait_for_shutdown(shutdown.clone()))
        .into_future();
        let index = tokio::spawn(indexer::run(client, conn, site, shutdown.clone()));
        let index = async {
            let result = index.await;
            signal.send_replace(true);
            result?
        };
        let http = async {
            tokio::pin!(server);
            let result = tokio::select! {
                result = &mut server => result,
                _ = wait_for_shutdown(shutdown) => {
                    match tokio::time::timeout(Duration::from_secs(10), &mut server).await {
                        Ok(result) => result,
                        Err(_) => {
                            log::warn!("HTTP connections exceeded the shutdown grace period");
                            Ok(())
                        }
                    }
                }
            };
            signal.send_replace(true);
            result
        };
        let (index, http) = tokio::join!(index, http);
        index?;
        http?;
        Ok(())
    });
    runtime.shutdown_timeout(Duration::from_secs(5));
    result
}

async fn wait_for_shutdown(mut shutdown: watch::Receiver<bool>) {
    let _ = shutdown.wait_for(|stop| *stop).await;
}

#[cfg(test)]
#[path = "main_tests.rs"]
mod test_support;

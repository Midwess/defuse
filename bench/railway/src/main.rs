mod host;
mod http;
mod railway;
mod ram;
mod report;
mod runner;
mod scenario;

use anyhow::{Context, Result, ensure};
use clap::Parser;
use hero::cancellation::{CancellationToken, FutureExtension};
use report::{Event, Report};
use serde_json::json;
use std::{
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::sync::Semaphore;
use url::Url;

const MIB: usize = 1024 * 1024;

#[derive(Parser)]
#[command(about = "Run native Elastic load tests with RAM-only content and a CSV stream")]
struct Args {
    #[arg(long, default_value = "midwess")]
    project: String,
    #[arg(long, default_value = "production")]
    environment: String,
    #[arg(long, default_value = "defuse-broker")]
    service: String,
    /// Explicit local or test endpoint. Disables Railway discovery and telemetry.
    #[arg(long)]
    broker: Option<Url>,
    /// Comma-separated client thresholds. Defaults to 50, 100, …, 2,000.
    #[arg(long, value_delimiter = ',')]
    clients: Vec<usize>,
    /// Run a chosen catalog slice for diagnosis.
    #[arg(long, value_parser = clap::value_parser!(u32).range(0..=99))]
    scenario_offset: Option<u32>,
    #[arg(long)]
    seed: Option<u64>,
    #[arg(long, default_value_t = 1_000_000_000)]
    bytes_per_client: u64,
    #[arg(long, default_value_t = 4, value_parser = clap::value_parser!(u32).range(1..=8))]
    chunk_mib: u32,
    #[arg(long, default_value_t = 12_288, value_parser = clap::value_parser!(u32).range(16..=32768))]
    ram_mib: u32,
    #[arg(long, default_value_t = 64, value_parser = clap::value_parser!(u32).range(1..=1000))]
    payload_parallelism: u32,
    #[arg(long, default_value_t = 1, value_parser = clap::value_parser!(u32).range(1..=8))]
    shards: u32,
    #[arg(long, default_value_t = 0)]
    shard: u32,
    /// Run every selected threshold even when an earlier threshold failed.
    #[arg(long)]
    continue_on_failure: bool,
    /// Do not create benchmark data. Verify Railway discovery and emit an initial sample.
    #[arg(long)]
    check: bool,
    /// Railway memory observation after clients disconnect.
    #[arg(long, default_value_t = 420)]
    idle_seconds: u64,
    /// Write event.csv and summarize.md to this directory instead of streaming CSV.
    #[arg(long)]
    report_dir: Option<PathBuf>,
    /// Remove a benchmark fixture named in an earlier CSV.
    #[arg(long)]
    cleanup_fixture: Option<String>,
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    let thresholds = if args.clients.is_empty() {
        (50..=2000).step_by(50).collect()
    } else {
        args.clients
    };
    ensure!(
        thresholds.iter().all(|&n| (1..=2000).contains(&n)),
        "client thresholds must be 1 through 2,000"
    );
    ensure!(
        !thresholds.is_empty() && thresholds.windows(2).all(|w| w[0] < w[1]),
        "client thresholds must increase"
    );
    ensure!(
        args.bytes_per_client > 0,
        "bytes-per-client must be positive"
    );
    ensure!(args.shard < args.shards, "invalid shard index");
    ensure!(
        args.shards == 1
            || (thresholds.len() == 1
                && thresholds[0] >= args.shards as usize
                && args.seed.is_some()
                && args.cleanup_fixture.is_none()),
        "a sharded run requires one threshold, one shared seed and at least one client per shard"
    );
    if let Some(name) = args.cleanup_fixture.as_ref() {
        ensure!(
            name.strip_prefix("defuse-railway-")
                .is_some_and(|id| id.len() == 16 && id.bytes().all(|c| c.is_ascii_hexdigit())),
            "cleanup requires a benchmark fixture name"
        );
    }
    let http = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .connect_timeout(Duration::from_secs(10))
        .timeout(Duration::from_secs(45))
        .build()?;
    let railway = if args.broker.is_none() {
        Some(
            railway::Railway::discover(
                &args.project,
                &args.environment,
                &args.service,
                http.clone(),
            )
            .await?,
        )
    } else {
        None
    };
    let endpoint = args
        .broker
        .or_else(|| railway.as_ref().map(|target| target.endpoint.clone()))
        .unwrap();
    ensure!(
        matches!(endpoint.scheme(), "ws" | "wss")
            && endpoint.host_str().is_some()
            && endpoint.username().is_empty()
            && endpoint.password().is_none()
            && endpoint.query().is_none()
            && endpoint.fragment().is_none(),
        "broker endpoint must be ws/wss with no credentials, query, or fragment"
    );
    defuse_elastic_native::execution::initialize(Default::default())?;
    let directory = args.report_dir.as_deref();
    let (report, report_worker) = Report::new(directory)?;
    let seed = args.seed.unwrap_or_else(rand::random);
    report.record(Event::new("runner", "configuration", json!({
        "thresholds":thresholds, "bytes_per_client":args.bytes_per_client,
        "chunk_mib":args.chunk_mib, "ram_mib":args.ram_mib, "payload_parallelism":args.payload_parallelism,
        "host":endpoint.host_str(), "scenario_count":scenario::COUNT, "seed":seed, "scenario_offset":args.scenario_offset,
        "shards":args.shards, "shard":args.shard,
    })));
    if args.check {
        let result = match railway {
            Some(target) => target.check(&report).await,
            None => Ok(()),
        };
        report.finish(report_worker)?;
        return result;
    }
    let stop = CancellationToken::new();
    let interrupt = stop.clone();
    let signal = tokio::spawn(async move {
        if tokio::signal::ctrl_c().await.is_ok() {
            interrupt.cancel();
        }
    });
    let monitor_stop = CancellationToken::new();
    let host_monitor = cfg!(target_os = "linux").then(|| {
        tokio::spawn(host::monitor(
            report.clone(),
            monitor_stop.clone(),
            args.shard,
        ))
    });
    let idle_deadline = Arc::new(AtomicU64::new(0));
    let monitor = railway.map(|target| {
        tokio::spawn(target.monitor(report.clone(), monitor_stop.clone(), idle_deadline.clone()))
    });
    let runner = runner::Runner {
        report: report.clone(),
        endpoint,
        http,
        budget: ram::RamIo::budget(args.ram_mib as usize * MIB),
        payload: Semaphore::new(args.payload_parallelism as usize),
        bytes: args.bytes_per_client,
        chunk: args.chunk_mib as usize * MIB,
        seed,
        scenario_offset: args.scenario_offset.map(|offset| offset as usize),
        shards: args.shards as usize,
        shard: args.shard as usize,
        connection: AtomicU64::new(0),
    };
    let mut failure = None;
    if let Some(name) = args.cleanup_fixture {
        failure = runner.cleanup(&name).await.err();
        let mut row = Event::new(
            "runner",
            "cleanup",
            json!({"fixture":name,"error":failure.as_ref().map(|error| report::safe_error(error))}),
        );
        row.status = if failure.is_some() { "failed" } else { "ok" };
        report.record(row);
    } else {
        for count in thresholds {
            if stop.is_cancelled() {
                break;
            }
            if let Err(error) = runner.threshold(count, &stop).await {
                eprintln!("Threshold {count}: {}", report::safe_error(&error));
                failure = Some(error);
                if !args.continue_on_failure {
                    break;
                }
            }
        }
    }
    if let Some(monitor) = monitor {
        let idle_at = report::now();
        if args.idle_seconds > 0 {
            idle_deadline.store(
                idle_at.saturating_add(args.idle_seconds.saturating_mul(1000)),
                Ordering::Release,
            );
        }
        report.record(Event::new(
            "runner",
            "idle-start",
            json!({"seconds":args.idle_seconds,"after":idle_at}),
        ));
        let _ = tokio::time::sleep(Duration::from_secs(args.idle_seconds))
            .with_cancel(&stop)
            .await;
        report.record(Event::new(
            "runner",
            "idle-end",
            json!({"seconds":(report::now()-idle_at)/1000}),
        ));
        if args.idle_seconds > 0 && !stop.is_cancelled() {
            let _ = tokio::time::sleep(Duration::from_secs(60))
                .with_cancel(&stop)
                .await;
        }
        monitor_stop.cancel();
        let checked = monitor
            .await
            .context("join Railway telemetry")
            .and_then(|result| result);
        if let Err(error) = checked {
            let mut event = Event::new(
                "railway",
                "telemetry-result",
                json!({"error":report::safe_error(&error)}),
            );
            event.status = "failed";
            report.record(event);
            failure.get_or_insert(error);
        }
    }
    if let Some(host_monitor) = host_monitor {
        monitor_stop.cancel();
        host_monitor
            .await
            .context("join benchmark host telemetry")?;
    }
    signal.abort();
    let mut end = Event::new(
        "runner",
        "benchmark-result",
        json!({
            "interrupted":stop.is_cancelled(), "error":failure.as_ref().map(|error| report::safe_error(error)),
        }),
    );
    end.status = if failure.is_some() || stop.is_cancelled() {
        "failed"
    } else {
        "ok"
    };
    report.record(end);
    report.finish(report_worker)?;
    ensure!(!stop.is_cancelled(), "benchmark interrupted");
    if let Some(error) = failure {
        return Err(error);
    }
    Ok(())
}

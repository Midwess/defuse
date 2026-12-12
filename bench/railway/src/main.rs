//! Broker load test with real Elastic clients. Every runner of a run takes its share of
//! the clients and follows one wall-clock timeline, so the read-pressure stages of all
//! runners overlap: phase A (write, publish, churn, publish, read a peer back) starts at
//! `--start-at`; stage k of the pressure starts `--phase-a-secs + k * --stage-secs` later.

mod client;
mod stats;

use anyhow::{Result, ensure};
use clap::Parser;
use client::{Client, Plan};
use hero::cancellation::CancellationToken;
use serde_json::json;
use stats::Stats;
use std::{
    path::PathBuf,
    sync::{Arc, Mutex, atomic::Ordering},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use url::Url;

#[derive(Parser)]
#[command(about = "Load a Defuse broker with real Elastic clients")]
struct Args {
    /// Broker WebSocket endpoint.
    #[arg(long)]
    broker: Url,
    /// Clients across all runners.
    #[arg(long, default_value_t = 250)]
    clients: usize,
    #[arg(long, default_value_t = 1)]
    shards: usize,
    #[arg(long, default_value_t = 0)]
    shard: usize,
    /// Names this run's folders; the same on every runner.
    #[arg(long)]
    run: String,
    #[arg(long, default_value_t = 1)]
    seed: u64,
    /// Small files each client writes.
    #[arg(long, default_value_t = 400)]
    files: u32,
    /// Largest small file in bytes; sizes are spread from 1 KiB up to this.
    #[arg(long, default_value_t = 16384)]
    small_max: u32,
    /// Size of each client's large file.
    #[arg(long, default_value_t = 64 << 20)]
    large_bytes: u64,
    /// Operations each client keeps in flight while writing and reading.
    #[arg(long, default_value_t = 8)]
    concurrency: usize,
    /// Broker requests each client keeps in flight, one stage per value.
    #[arg(long, value_delimiter = ',', default_value = "1,4,10,20,40")]
    inflight: Vec<usize>,
    #[arg(long, default_value_t = 60)]
    stage_secs: u64,
    /// Unix time phase A starts on every runner. Defaults to now.
    #[arg(long)]
    start_at: Option<u64>,
    /// Seconds from the start to the first pressure stage.
    #[arg(long, default_value_t = 600)]
    phase_a_secs: u64,
    /// Each client's memory cache in MiB.
    #[arg(long, default_value_t = 32)]
    memory_mib: u32,
    /// Leave the published trees in place.
    #[arg(long)]
    keep: bool,
    #[arg(long)]
    report_dir: Option<PathBuf>,
}

fn unix() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
}

/// The instant of Unix time `at`, or now when it has passed.
fn instant_at(at: u64) -> Instant {
    Instant::now() + Duration::from_secs(at.saturating_sub(unix()))
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    ensure!(args.shard < args.shards, "invalid shard");
    ensure!(args.clients >= args.shards, "fewer clients than runners");
    ensure!(!args.inflight.is_empty(), "no pressure stages");
    let mine: Vec<usize> = (0..args.clients)
        .filter(|client| client % args.shards == args.shard)
        .collect();
    let start = args.start_at.unwrap_or_else(unix);
    let late = unix().saturating_sub(start);
    tokio::time::sleep_until(instant_at(start).into()).await;
    let plan = Arc::new(Plan {
        broker: args.broker.clone(),
        run: args.run.clone(),
        seed: args.seed,
        files: args.files,
        small_max: args.small_max,
        large: args.large_bytes,
        concurrency: args.concurrency,
        memory_mib: args.memory_mib,
    });
    let token = CancellationToken::new();
    let progress = |what: &str| eprintln!("[shard {}] {} {what}", args.shard, unix());
    progress(&format!("phase A: {} clients, {late} s late", mine.len()));

    // Phase A: connect, write and publish, churn and publish, each client by the first
    // pressure stage at the latest: past it the client's work is cancelled.
    let started = Instant::now();
    let phase_a = Arc::new(Mutex::new(Stats::default()));
    let deadline = token.child_token();
    deadline.cancel_after(
        instant_at(start + args.phase_a_secs).saturating_duration_since(Instant::now()),
    );
    let tasks = mine.iter().map(|&index| {
        let (plan, root, token, phase_a) = (
            plan.clone(),
            token.clone(),
            deadline.clone(),
            phase_a.clone(),
        );
        tokio::spawn(async move {
            let connected = Instant::now();
            // The connection outlives phase A: only the work is cut at the deadline.
            let client = match Client::connect(plan, index, &root).await {
                Ok(client) => client,
                Err(error) => {
                    phase_a.lock().unwrap().error("connect", error);
                    return None;
                }
            };
            phase_a
                .lock()
                .unwrap()
                .record("connect", connected.elapsed());
            let client = Arc::new(client);
            let worked = async {
                client.build(&token).await?;
                client.churn(&token).await
            }
            .await;
            match worked {
                Ok(()) => client.completed.store(true, Ordering::Release),
                Err(_) if token.is_cancelled() => {
                    phase_a.lock().unwrap().error("phase A", "timed out")
                }
                Err(error) => phase_a.lock().unwrap().error("phase A", error),
            }
            Some(client)
        })
    });
    let clients: Vec<Arc<Client>> = futures_util::future::join_all(tasks)
        .await
        .into_iter()
        .filter_map(|task| task.ok().flatten())
        .collect();
    let written_secs = started.elapsed().as_secs_f64();
    progress(&format!(
        "wrote and published in {written_secs:.1} s; verifying peers"
    ));

    // Each client reads the next complete client's tree, published by now. A client whose
    // publications failed is never read: its tree is not the expected one.
    let complete: Vec<usize> = clients
        .iter()
        .filter(|client| client.completed.load(Ordering::Acquire))
        .map(|client| client.index)
        .collect();
    let verified = Instant::now();
    let reads = clients
        .iter()
        .enumerate()
        .filter(|_| !complete.is_empty())
        .map(|(k, client)| {
            let peer = complete[(k + 1) % complete.len()];
            let (client, token) = (client.clone(), token.clone());
            tokio::spawn(async move { client.verify(peer, &token).await })
        });
    let mut folders = Vec::new();
    let mut verify_errors = Stats::default();
    for result in futures_util::future::join_all(reads).await {
        match result {
            Ok(Ok(found)) => folders.extend(found),
            Ok(Err(error)) => verify_errors.error("verify", error),
            Err(error) => verify_errors.error("verify", error),
        }
    }
    let verify_secs = verified.elapsed().as_secs_f64();
    let folders = Arc::new(folders);
    progress(&format!(
        "verified in {verify_secs:.1} s; {} folders for pressure",
        folders.len()
    ));

    // Read pressure, one stage per in-flight count, on the shared timeline.
    let mut stages = Vec::new();
    let mut at = instant_at(start + args.phase_a_secs).max(Instant::now());
    for &per_client in &args.inflight {
        tokio::time::sleep_until(at.into()).await;
        let until = at + Duration::from_secs(args.stage_secs);
        let began = unix();
        progress(&format!("stage: {per_client} in flight per client"));
        let stage = Arc::new(Mutex::new(Stats::default()));
        let tasks = clients.iter().map(|client| {
            let (client, folders, stage, token) = (
                client.clone(),
                folders.clone(),
                stage.clone(),
                token.clone(),
            );
            tokio::spawn(async move {
                if let Err(error) = client
                    .pressure(folders, per_client, until, stage.clone(), &token)
                    .await
                {
                    stage.lock().unwrap().error("pressure", error);
                }
            })
        });
        futures_util::future::join_all(tasks).await;
        let stats = stage.lock().unwrap().clone();
        stages.push(json!({
            "per_client": per_client,
            "planned_total": per_client * args.clients,
            "clients_here": clients.len(),
            "started_unix": began,
            "secs": args.stage_secs,
            "stats": stats.to_json(),
        }));
        at = until;
    }

    // Removal, published, unless the trees are kept.
    let cleanup = Arc::new(Mutex::new(Stats::default()));
    if !args.keep {
        progress("removing the trees");
        let tasks = clients.iter().map(|client| {
            let (client, cleanup, token) = (client.clone(), cleanup.clone(), token.clone());
            tokio::spawn(async move {
                if let Err(error) = client.clean(&token).await {
                    cleanup.lock().unwrap().error("clean", error);
                }
            })
        });
        futures_util::future::join_all(tasks).await;
    }
    let mut work = phase_a.lock().unwrap().clone();
    work.merge(&verify_errors);
    let mut written = 0;
    let mut read = 0;
    let mut mismatches = 0;
    for client in &clients {
        work.merge(&client.stats.lock().unwrap());
        written += client.written.load(Ordering::Relaxed);
        read += client.read.load(Ordering::Relaxed);
        mismatches += client.mismatches.load(Ordering::Relaxed);
    }
    futures_util::future::join_all(clients.iter().map(|client| client.close(&token))).await;

    let report = json!({
        "shard": args.shard,
        "shards": args.shards,
        "clients": args.clients,
        "clients_here": mine.len(),
        "connected_here": clients.len(),
        "completed_here": complete.len(),
        "late_secs": late,
        "run": args.run,
        "files": args.files,
        "large_bytes": args.large_bytes,
        "phase_a_secs": written_secs,
        "verify_secs": verify_secs,
        "bytes_written": written,
        "bytes_read": read,
        "mismatches": mismatches,
        "work": work.to_json(),
        "cleanup": cleanup.lock().unwrap().to_json(),
        "stages": stages,
    });
    let text = serde_json::to_string_pretty(&report)?;
    match &args.report_dir {
        Some(dir) => {
            std::fs::create_dir_all(dir)?;
            std::fs::write(dir.join(format!("shard-{}.json", args.shard)), &text)?;
        }
        None => println!("{text}"),
    }
    progress(&format!(
        "done: {} clients, {:.0} MB written, {:.0} MB read, {mismatches} mismatches",
        clients.len(),
        written as f64 / 1e6,
        read as f64 / 1e6
    ));
    ensure!(mismatches == 0, "{mismatches} contents did not match");
    Ok(())
}

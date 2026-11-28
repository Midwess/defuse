use crate::report::{Event, Report};
use hero::cancellation::CancellationToken;
use serde_json::json;
use std::time::Duration;

pub async fn monitor(report: Report, stop: CancellationToken, shard: u32) {
    let mut timer = tokio::time::interval(Duration::from_secs(5));
    timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            biased;
            _ = stop.cancelled() => return,
            _ = timer.tick() => {
                if let Some((rx, tx)) = network() {
                    report.record(Event::new(
                        "runner", "host-network",
                        json!({"shard":shard,"rx_bytes_total":rx,"tx_bytes_total":tx}),
                    ));
                }
            }
        }
    }
}

fn network() -> Option<(u64, u64)> {
    let devices = std::fs::read_to_string("/proc/net/dev").ok()?;
    let mut rx = 0u64;
    let mut tx = 0u64;
    for (interface, counters) in devices.lines().filter_map(|line| line.split_once(':')) {
        if interface.trim() == "lo" {
            continue;
        }
        let mut counters = counters.split_whitespace();
        rx = rx.checked_add(counters.next()?.parse().ok()?)?;
        tx = tx.checked_add(counters.nth(7)?.parse().ok()?)?;
    }
    Some((rx, tx))
}

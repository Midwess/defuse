# Broker benchmark

Real Elastic clients against a broker's WebSocket endpoint. Each client is the runtime
`elastic-cli` mounts with (`LocalRuntime`), with its own cache folder and broker session.
Contents are a function of a seed and an offset, so any client checks any other's files
byte for byte without storing them.

## What a run does

Every runner takes its share of `--clients` and follows one wall-clock timeline.

1. **Phase A**, from `--start-at`: each client writes `--files` small files (1 KiB to
   `--small-max`, 50 per folder) and a `--large-bytes` file, and publishes. It then
   rewrites, renames and unlinks part of the small files, adds new ones, rewrites 4 MiB
   of the large file, and publishes again. Each client then reads the next client's
   published tree through its own cache and checks every listing and byte.
2. **Read pressure**, from `--start-at + --phase-a-secs`: one stage of `--stage-secs` per
   value of `--inflight`. In each stage every client keeps that many broker `graph`
   requests in flight (a folder listing or an inode, as an uncached `ls` or `stat`
   sends), over the folders it read. With 250 clients, `1,4,10,20,40` holds 250, 1,000,
   2,500, 5,000 and 10,000 requests in flight.
3. Each client removes its tree and publishes the removal, unless `--keep` is given.

Each runner writes `shard-<n>.json`: latency histograms per operation, errors, bytes
written and read, and content mismatches. `merge-reports.py` merges them into
`report.json` and `summarize.md`.

## Run on GitHub

Dispatch **Broker benchmark** in this repository's Actions with the broker URL. The
defaults run 250 clients on 10 runners. `lead_secs` must cover the build, so that every
runner is ready at the shared start. Broker memory and CPU are in the broker's own
health log (`Broker cache and background work`).

## Run locally

Put a checkout of the engine revision from [engine.ref](../../engine.ref) in `engine/`,
copy this directory to `engine/bench/railway`, run `sh bench/railway/attach-workspace.sh`
in `engine/`, then:

```sh
cargo run --release -p defuse-bench-railway -- --broker ws://127.0.0.1:7200 \
  --clients 6 --shards 2 --shard 0 --run local1 --files 60 --large-bytes 8388608 \
  --inflight 1,4 --stage-secs 10 --phase-a-secs 0 --report-dir /tmp/bench
```

Start the other shards with the same arguments and `--shard 1`, and so on.

Each published run adds about `clients × (large-bytes + files × 9 KiB)` to the broker's
bucket. Removal unlinks the files; their segments leave the bucket only when broker
reclamation runs.

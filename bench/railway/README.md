# Railway broker benchmark

This Rust binary runs native Elastic against a broker's public WebSocket
endpoint. It generates deterministic payloads in memory and uses a RAM-only
adapter for Elastic's local frame cache. Signed uploads and downloads use the
broker's actual object store. The runner writes CSV to stdout by default and
progress to stderr. It creates no client-side payload, cache, or fixture
files. Cargo maintains its normal build artifacts.

## Run

Put a checkout of the engine revision from [engine.ref](../../engine.ref) in the
release repository's `engine/` directory. To run Cargo directly, copy this
directory to `engine/bench/railway` and run
`sh bench/railway/attach-workspace.sh` from `engine/`. Run the Cargo examples
below from there. To build the worker image from the release repository root,
run `docker build -f bench/railway/Dockerfile -t defuse-bench-railway .` and
set `BROKER_URL` when deploying the worker.

Install Railway CLI and run `railway login`. The runner reads the CLI's
project listing, resolves the selected service's public domain, and uses the
Railway API for deployment logs and resource samples. It reads the CLI token
from `~/.railway/config.json` or uses `RAILWAY_API_TOKEN` when the CLI does
not store a token in that file. The default target is the `defuse-broker`
service in the `production` environment of the `midwess` project.

Check discovery and telemetry before generating load.

```sh
cargo run --locked --release -p defuse-bench-railway -- --check
```

Run a small test against a disposable volume. Each threshold creates a uniquely
named directory on the broker and retains its published data for later runs.

```sh
cargo run --locked --release -p defuse-bench-railway -- \
  --clients 10 --bytes-per-client 16777216
```

Use `--report-dir` to save `event.csv` and `summarize.md` together.

```sh
report_dir=".dev/benchmarks/report-$(date -u +%Y%m%dT%H%M%SZ)"
cargo run --locked --release -p defuse-bench-railway -- \
  --project midwess --service defuse-broker --report-dir "$report_dir"
```

The full ladder starts at 50 clients and increases by 50 through 2,000.
Each client runs one of 100 deterministic plans, then publishes **1 GB** in
chunks and reads it back through a fresh RAM cache. The full ladder requests
**41 TB uploaded and 41 TB read back**, plus the scenario traffic. It
stops at the first failing threshold. Use `--continue-on-failure` to collect
results at later thresholds. The final level alone requests 2 TB in each
direction.

Independent sessions remain connected at each threshold. The number of
simultaneous payload-producing tasks defaults to 64 and is configurable with
`--payload-parallelism`. The RAM cache has a separate global budget. Each
client's pending data is published one chunk at a time. The bulk writer releases
cached payload pages after publication so the RAM budget can be shared across
sessions. Switch to `--broker ws://127.0.0.1:7200` for local tests
without Railway telemetry.

## Inspect and repeat

The CSV contains UTC timestamps, threshold, client and scenario IDs, bytes,
status, elapsed microseconds, MiB/s for byte-bearing timed events, and structured details. It records Elastic API
operations, data generation, broker queue-to-dispatch and dispatch-to-reply
timings, standalone and grouped RPCs, S3 response and body timings, Railway
health and error logs, CPU/memory/network samples, and cleanup results. An `EndWrite` send
is one-way. The final memory summary compares the baseline, peak, and
first sample after seven idle minutes. The test fails on client or cleanup
errors, incomplete Railway telemetry, or a change in deployment.

Match the CSV's `trace` and request `tag` to the same fields in broker logs.
The broker image includes phase timing support. To collect phase detail, set
`RUST_LOG=warn,defuse_broker=info,defuse_broker::timing=debug` in the test
environment before starting the run.

On Linux with glibc, the broker trims unused allocator pages after 30 quiet
seconds and again after four idle minutes. While the broker remains idle, it
checks RSS every 30 seconds and trims again if background work has added at
least 128 MiB since the last trim. Each trim logs RSS before and after the call.

## Run on GitHub Actions

Dispatch **Broker benchmark** with a WebSocket endpoint, a total client count
from 4 through 2,000, and the bytes per client. Four runners split that count
and wait at the same load barrier. The payload cap defaults to 48 across all
four runners. Set `end_clients` to queue the next threshold in increments of
50 after all four runners and the combined report pass. Use **Re-run all jobs**
to retry a threshold so all four runners share a fresh seed.

```sh
gh workflow run benchmark.yml --repo Midwess/defuse \
  -f broker_url=wss://files.example.com \
  -f clients=1550 -f end_clients=2000 -f bytes_per_client=25165824
```

The workflow uploads each runner's report and a combined `event.csv` and
`summarize.md`. The combined report includes bulk throughput, broker RPC
latency, and missing or failed runners. GitHub runs against the supplied
endpoint collect client-side telemetry. The Railway CLI mode above also
collects broker CPU, memory, network, and cleanup logs.

Use `--seed` to repeat the payload pattern and `--scenario-offset` to isolate a
catalog case. The actions in `scenario/catalog.rs` are sequences of
`Events` passed to `scenario::execute`. The bulk phase verifies every byte
with payloads regenerated from the original seed. Scenario reads check the
returned length. Mutation, retry, and concurrency behavior is tested through
Elastic APIs, so protocol messages internal to those APIs are covered when
the client invokes them.

Fixture names and cleanup outcomes are in the CSV. To retry a failed cleanup,
pass the name to `--cleanup-fixture` against the same broker. The broker
reclaims the physical objects in the background.

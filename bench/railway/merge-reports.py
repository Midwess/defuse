import argparse
from collections import Counter, defaultdict
import csv
import json
from pathlib import Path


PHASES = (
    "bulk-write", "bulk-flush", "bulk-publish", "bulk-cold-read",
    "controller-write", "controller-flush", "controller-sequential-read", "controller-repeat-read",
)
MIB = 1024 * 1024


def latency_bucket(micros):
    width = 1 << max(0, micros.bit_length() - 4)
    return micros | (width - 1)


def percentile(buckets, percent):
    rank = (buckets.total() * percent + 99) // 100
    for bucket, count in sorted(buckets.items()):
        rank -= count
        if rank <= 0:
            return bucket / 1000
    return 0


def merge(args):
    args.output.mkdir(parents=True, exist_ok=True)
    phases = {}
    latency = defaultdict(Counter)
    rejected = Counter()
    runners = []
    starts = []
    writer = None

    with (args.output / "event.csv").open("w", newline="") as output:
        for shard in range(args.runners):
            expected = args.clients * (shard + 1) // args.runners - args.clients * shard // args.runners
            directory = args.shards / f"defuse-benchmark-{args.attempt}-shard-{shard}"
            source = directory / "event.csv"
            passed = 0
            status = "missing report"
            if not source.is_file():
                runners.append((shard, expected, passed, status))
                continue

            completed = False
            result = None
            with source.open(newline="") as events:
                reader = csv.DictReader(events)
                if not reader.fieldnames:
                    runners.append((shard, expected, passed, "empty report"))
                    continue
                if writer is None:
                    writer = csv.DictWriter(output, fieldnames=["shard", *reader.fieldnames])
                    writer.writeheader()
                for event in reader:
                    writer.writerow({"shard": shard, **event})
                    source_name = event["source"]
                    name = event["event"]
                    if source_name == "runner":
                        if name == "benchmark-result":
                            result = event["status"]
                        if int(event["clients"]) != args.clients:
                            continue
                        if name == "load-start":
                            starts.append(int(event["utc_ms"]))
                        if name == "threshold-result":
                            counts = json.loads(event["details_json"])
                            passed = counts["passed"]
                            completed = passed == expected and counts["failed"] == 0
                    elif int(event["clients"]) != args.clients:
                        continue
                    elif source_name == "elastic" and event["status"] == "ok" and name in PHASES:
                        end = int(event["utc_ms"]) * 1000
                        start = end - int(event["elapsed_us"])
                        phase = phases.setdefault(name, [0, 0, start, end])
                        phase[0] += int(event["bytes"])
                        phase[1] += 1
                        phase[2] = min(phase[2], start)
                        phase[3] = max(phase[3], end)
                    elif source_name == "broker-client" and name == "reply":
                        details = json.loads(event["details_json"])
                        operation = details["operation"]
                        if event["status"] == "ok":
                            latency[operation][latency_bucket(int(event["elapsed_us"]))] += 1
                        elif details.get("rejection"):
                            rejected[operation, details["rejection"]] += 1
            status = "passed" if result == "ok" and completed else "failed or incomplete"
            runners.append((shard, expected, passed, status))

    passed = sum(row[2] for row in runners)
    lines = [
        "# Broker benchmark",
        "",
        f"{passed}/{args.clients} clients completed across {args.runners} GitHub runners.",
        "",
        "| Runner | Expected clients | Passed | Status |",
        "| ---: | ---: | ---: | --- |",
        *(f"| {shard} | {expected} | {count} | {status} |" for shard, expected, count, status in runners),
    ]
    if len(starts) == args.runners:
        lines += ["", f"Load start skew was {max(starts) - min(starts)} ms."]
    if phases:
        lines += [
            "",
            "Throughput uses the shared time window for each phase.",
            "",
            "| Phase | Operations | MiB | MiB/s |",
            "| --- | ---: | ---: | ---: |",
        ]
        for name in PHASES:
            if name in phases:
                total, operations, start, end = phases[name]
                mib = total / MIB
                rate = f"{mib * 1_000_000 / (end - start):.2f}" if end > start else "—"
                lines.append(f"| {name} | {operations} | {mib:.2f} | {rate} |")
    if latency:
        lines += [
            "",
            "Broker latency covers successful replies. Percentiles use histogram bucket upper bounds.",
            "",
            "| Request | Samples | p50 ms | p95 ms | p99 ms |",
            "| --- | ---: | ---: | ---: | ---: |",
        ]
        for operation, buckets in sorted(latency.items()):
            results = " | ".join(f"{percentile(buckets, p):.3f}" for p in (50, 95, 99))
            lines.append(f"| {operation} | {buckets.total()} | {results} |")
    if rejected:
        lines += [
            "",
            "| Request | Rejection | Replies |",
            "| --- | --- | ---: |",
            *(f"| {operation} | {code} | {count} |" for (operation, code), count in sorted(rejected.items())),
        ]
    (args.output / "summarize.md").write_text("\n".join(lines) + "\n", encoding="utf-8")
    return all(row[3] == "passed" for row in runners)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("clients", type=int)
    parser.add_argument("attempt", type=int)
    parser.add_argument("shards", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--runners", type=int, choices=(4, 8), default=4)
    raise SystemExit(0 if merge(parser.parse_args()) else 1)

#!/usr/bin/env python3
"""Merge the runners' shard-*.json reports into report.json and summarize.md.

Usage: merge-reports.py <directory with shard reports, searched recursively> <output directory>
Exits non-zero when a runner is missing, a content check failed, or a stage had errors.
"""
import glob
import json
import os
import sys


def merge_histograms(histograms):
    total = {"count": 0, "sum_us": 0, "max_us": 0, "buckets": {}}
    for h in histograms:
        total["count"] += h["count"]
        total["sum_us"] += h["sum_us"]
        total["max_us"] = max(total["max_us"], h["max_us"])
        for bucket, n in h["buckets"].items():
            total["buckets"][bucket] = total["buckets"].get(bucket, 0) + n
    return total


def percentile(h, p):
    """The upper edge of the bucket holding the p-th percentile, in milliseconds."""
    if h["count"] == 0:
        return None
    rank, seen = p / 100 * h["count"], 0
    for bucket in sorted(h["buckets"], key=int):
        seen += h["buckets"][bucket]
        if seen >= rank:
            return min(2 ** ((int(bucket) + 1) / 8), h["max_us"]) / 1000
    return h["max_us"] / 1000


def merge_stats(stats):
    ops, errors = {}, {}
    for s in stats:
        for op, h in s["ops"].items():
            ops.setdefault(op, []).append(h)
        for error, n in s["errors"].items():
            errors[error] = errors.get(error, 0) + n
    return {"ops": {op: merge_histograms(hs) for op, hs in ops.items()}, "errors": errors}


def ms(value):
    return "–" if value is None else f"{value:,.1f}"


def table(ops):
    lines = ["| Operation | Count | Mean ms | p50 | p90 | p99 | Max |", "|---|---:|---:|---:|---:|---:|---:|"]
    for op, h in sorted(ops.items()):
        mean = h["sum_us"] / h["count"] / 1000 if h["count"] else None
        lines.append(
            f"| {op} | {h['count']:,} | {ms(mean)} | {ms(percentile(h, 50))} | {ms(percentile(h, 90))} "
            f"| {ms(percentile(h, 99))} | {ms(h['max_us'] / 1000)} |"
        )
    return lines


def main():
    source, output = sys.argv[1], sys.argv[2]
    reports = [json.load(open(path)) for path in glob.glob(os.path.join(source, "**", "shard-*.json"), recursive=True)]
    if not reports:
        print("no shard reports", file=sys.stderr)
        return 1
    shards = reports[0]["shards"]
    present = sorted(r["shard"] for r in reports)
    work = merge_stats(r["work"] for r in reports)
    stages = []
    for k, stage in enumerate(reports[0]["stages"]):
        parts = [r["stages"][k] for r in reports if k < len(r["stages"])]
        stats = merge_stats(p["stats"] for p in parts)
        graph = stats["ops"].get("graph", {"count": 0, "sum_us": 0, "max_us": 0, "buckets": {}})
        clients = sum(p["clients_here"] for p in parts)
        stages.append({
            "per_client": stage["per_client"],
            "in_flight": stage["per_client"] * clients,
            "clients": clients,
            "secs": stage["secs"],
            "requests": graph["count"],
            "per_second": graph["count"] / stage["secs"],
            "errors": sum(stats["errors"].values()),
            "stats": stats,
            "started": sorted(p["started_unix"] for p in parts),
        })
    combined = {
        "runners": f"{len(reports)}/{shards}",
        "missing_runners": sorted(set(range(shards)) - set(present)),
        "clients": reports[0]["clients"],
        "connected": sum(r["connected_here"] for r in reports),
        "completed": sum(r.get("completed_here", 0) for r in reports),
        "late_secs": max(r["late_secs"] for r in reports),
        "bytes_written": sum(r["bytes_written"] for r in reports),
        "bytes_read": sum(r["bytes_read"] for r in reports),
        "mismatches": sum(r["mismatches"] for r in reports),
        "phase_a_secs": max(r["phase_a_secs"] for r in reports),
        "verify_secs": max(r["verify_secs"] for r in reports),
        "work": work,
        "stages": stages,
    }
    os.makedirs(output, exist_ok=True)
    json.dump(combined, open(os.path.join(output, "report.json"), "w"), indent=2)

    lines = [
        f"# Broker benchmark: {combined['connected']}/{combined['clients']} clients on {combined['runners']} runners",
        "",
        f"- {combined['completed']} of {combined['connected']} clients completed both publications; "
        "only their trees are read back.",
        f"- Written {combined['bytes_written'] / 1e9:,.2f} GB, read back {combined['bytes_read'] / 1e9:,.2f} GB, "
        f"**{combined['mismatches']} content mismatches**.",
        f"- Phase A (write, publish, churn, publish) took up to {combined['phase_a_secs']:,.0f} s per runner; "
        f"reading peers back up to {combined['verify_secs']:,.0f} s. Latest runner start: {combined['late_secs']} s late.",
    ]
    if combined["missing_runners"]:
        lines.append(f"- **Missing runners: {combined['missing_runners']}**")
    lines += ["", "## Read pressure (broker graph requests)", "",
              "| In flight | Clients | Requests | Per second | Mean ms | p50 | p99 | Max | Errors | Start spread s |",
              "|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|"]
    for s in stages:
        g = s["stats"]["ops"].get("graph", {"count": 0, "sum_us": 0, "max_us": 0, "buckets": {}})
        mean = g["sum_us"] / g["count"] / 1000 if g["count"] else None
        spread = s["started"][-1] - s["started"][0] if s["started"] else 0
        lines.append(
            f"| {s['in_flight']:,} | {s['clients']} | {s['requests']:,} | {s['per_second']:,.0f} | {ms(mean)} "
            f"| {ms(percentile(g, 50))} | {ms(percentile(g, 99))} | {ms(g['max_us'] / 1000)} | {s['errors']:,} | {spread} |"
        )
    lines += ["", "## Client work", ""] + table(work["ops"])
    errors = dict(work["errors"])
    for s in stages:
        for e, n in s["stats"]["errors"].items():
            errors[f"[{s['in_flight']} in flight] {e}"] = errors.get(f"[{s['in_flight']} in flight] {e}", 0) + n
    if errors:
        lines += ["", "## Errors", "", "| Count | Error |", "|---:|---|"]
        lines += [f"| {n:,} | {e} |" for e, n in sorted(errors.items(), key=lambda x: -x[1])[:40]]
    open(os.path.join(output, "summarize.md"), "w").write("\n".join(lines) + "\n")
    print("\n".join(lines))
    failed = combined["missing_runners"] or combined["mismatches"] or any(s["errors"] for s in stages)
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())

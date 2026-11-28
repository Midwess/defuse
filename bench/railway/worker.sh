#!/bin/sh
set -eu

ulimit -n 8192
: "${BROKER_URL:?Set BROKER_URL to the benchmark broker WebSocket endpoint}"
while :; do
    for job in /tmp/defuse-bench-*/run; do
        [ -f "$job" ] || continue
        directory=${job%/*}
        mv "$job" "$directory/running"
        read -r clients seed shard shards transfers bytes < "$directory/running"
        status=0
        defuse-bench-railway \
            --broker "$BROKER_URL" \
            --clients "$clients" --seed "$seed" --shard "$shard" --shards "$shards" \
            --bytes-per-client "$bytes" --ram-mib 4096 --payload-parallelism "$transfers" \
            --report-dir "$directory/report" > "$directory/progress.log" 2>&1 || status=$?
        printf '%s\n' "$status" > "$directory/status.tmp"
        mv "$directory/status.tmp" "$directory/status"
    done
    sleep 1
done

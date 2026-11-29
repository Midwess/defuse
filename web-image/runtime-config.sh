#!/bin/sh
set -eu

: "${BROKER_URL:?Set BROKER_URL to the public broker WebSocket URL}"
case "$BROKER_URL" in
    ws://?*|wss://?*) ;;
    *) echo 'BROKER_URL must start with ws:// or wss://' >&2; exit 1 ;;
esac

jq -ncr --arg brokerUrl "$BROKER_URL" \
    '"globalThis.__DEFUSE_RUNTIME_CONFIG__ = " + ({$brokerUrl} | tojson) + ";"' \
    > /tmp/defuse-config.js

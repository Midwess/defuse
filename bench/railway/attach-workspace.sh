#!/bin/sh
set -eu

if ! grep -qF '"bench/railway"' Cargo.toml; then
    manifest=$(mktemp ./Cargo.toml.XXXXXX)
    awk '/^members = \[/{print; print "    \"bench/railway\","; next} {print}' Cargo.toml > "$manifest"
    mv "$manifest" Cargo.toml
    cargo update --workspace
fi

#!/usr/bin/env bash
# Reproducible local benchmark: Naive sequential vs. Celerus cold / cached / sandboxed
# Copyright 2026 Acculoe Futureworks (Apache-2.0)
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
CELERUS="${CELERUS_BIN:-celerus}"

echo "=== Celerus Benchmark ==="
"$CELERUS" -C "$ROOT" status
echo ""

"$CELERUS" -C "$ROOT" cache clean >/dev/null

echo "--- 1. Naive sequential (cargo check && cargo test) ---"
t0=$(date +%s%3N)
(cd "$ROOT" && cargo check --all-targets --quiet && cargo test --quiet >/dev/null)
t1=$(date +%s%3N)
echo "Naive sequential: $((t1 - t0)) ms"

echo "--- 2. Celerus cold run ---"
t0=$(date +%s%3N)
"$CELERUS" -C "$ROOT" run >/dev/null
t1=$(date +%s%3N)
echo "Celerus cold:     $((t1 - t0)) ms"

echo "--- 3. Celerus warm BLAKE3 cached run ---"
t0=$(date +%s%3N)
"$CELERUS" -C "$ROOT" run >/dev/null
t1=$(date +%s%3N)
echo "Celerus cached:   $((t1 - t0)) ms"

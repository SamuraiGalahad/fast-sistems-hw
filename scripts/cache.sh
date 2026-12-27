#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
out="${OUT:-.run/results/cache-v2}"
mkdir -p "$out" .run
go build -o .run/cachecheck ./cmd/cachecheck
.run/cachecheck 2> "$out/run.log" | gzip -c > "$out/requests.tsv.gz"
python3 scripts/cache_results.py "$out/requests.tsv.gz" | tee "$out/results.log"

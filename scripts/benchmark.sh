#!/usr/bin/env bash
set -eu
cd "$(dirname "$0")/.."
mkdir -p .run
redis-server --bind 127.0.0.1 --port 16390 --save "" --appendonly no > .run/bench-redis.log 2>&1 &
rp=$!
trap 'kill "$rp" 2>/dev/null || true' EXIT
sleep 1
kill -0 "$rp"
PULSE_TEST_REDIS=127.0.0.1:16390 go test -run '^$' -bench BenchmarkForecast -benchmem -benchtime=10000x -count=5 ./cmd/service

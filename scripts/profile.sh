#!/usr/bin/env bash
# A private Redis instance and a macOS/Linux service for local pprof.
set -eu
cd "$(dirname "$0")/.."
mkdir -p .run/profile
go build -o .run/pulse ./cmd/service
go build -o .run/load ./cmd/load
redis-server --bind 127.0.0.1 --port 16388 --save "" --appendonly no --maxmemory 64mb --maxmemory-policy allkeys-lru > .run/profile/redis.log 2>&1 &
rp=$!
LISTEN=127.0.0.1:18088 REDIS_ADDR=127.0.0.1:16388 .run/pulse > .run/profile/service.log 2>&1 &
sp=$!
trap 'kill "$sp" "$rp" 2>/dev/null || true' EXIT
sleep 1
kill -0 "$sp" "$rp"
curl -fsS http://127.0.0.1:18088/readyz
curl -fsS 'http://127.0.0.1:6060/debug/pprof/profile?seconds=12' -o .run/profile/cpu.pprof &
pid=$!
.run/load -url http://127.0.0.1:18088/analyze -rps 1250 -seconds 20 > .run/profile/local-load.log
wait "$pid"
go tool pprof -top -nodecount=12 .run/pulse .run/profile/cpu.pprof > .run/profile/profile.log
cat .run/profile/local-load.log .run/profile/profile.log

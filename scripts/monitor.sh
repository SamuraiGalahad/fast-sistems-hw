#!/usr/bin/env bash
set -eu
cd "$(dirname "$0")/.."
source scripts/context.sh
test "$(kubectl config current-context)" = kind-pulse-lab
pids=()
finish(){ for pid in "${pids[@]}";do kill "$pid" 2>/dev/null || true;done; }
trap finish EXIT INT TERM
for spec in grafana:13000:3000 mon-prometheus-server:19090:80 mon-alertmanager:19093:9093;do
  kubectl -n pulse port-forward --address 127.0.0.1 "svc/${spec%%:*}" "${spec#*:}" &
  pids+=("$!")
done
wait

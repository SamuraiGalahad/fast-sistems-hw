#!/usr/bin/env bash
set -eu
[ "$(kubectl config current-context)" = kind-pulse-lab ] || { echo "Expected kind-pulse-lab"; exit 1; }
out="${OUT:-.run/results}"
mkdir -p "$out"
driver="${DRIVER:-.run/load}"
base=http://127.0.0.1:18080
k(){ kubectl -n pulse "$@"; }
k rollout status deployment/pulse --timeout=90s
for i in {1..36};do
  ready=$(k get deployment pulse -o jsonpath='{.status.readyReplicas}')
  if [[ "$ready" = 2 && "$(k get hpa pulse -o jsonpath='{.status.currentReplicas}')" = 2 ]]; then break;fi
  sleep 5
done
k get pods > "$out/pods-before.log"
k get hpa > "$out/hpa-before.log"
date -u +%s > "$out/start.epoch"
(
  for i in {1..38};do
    date -u +%FT%TZ
    k get hpa pulse
    k get deployment pulse
    k top pods -l app=pulse || true
    sleep 10
  done
) > "$out/scaling.log" 2>&1 &
watcher=$!
(
  for i in {1..300};do
    printf '%s ' "$(date -u +%FT%TZ)"
    curl --max-time 1 -s -o /dev/null -w '%{http_code}\n' "$base/analyze" || true
    sleep 0.97
  done
) > "$out/probes.log" &
probes=$!
"$driver" -rps 500 -seconds 300 > "$out/steady.log" || cat "$out/steady.log"
k get pods > "$out/pods-steady.log"
k get hpa > "$out/hpa-steady.log"
"$driver" -rps 1250 -seconds 60 > "$out/peak.log" || cat "$out/peak.log"
date -u +%s > "$out/end.epoch"
k describe hpa pulse > "$out/hpa-detail.log"
k get pods > "$out/pods-peak.log"
curl -fsS "$base/metrics" > "$out/metrics.txt"
k logs -l app=pulse --prefix --tail=20 > "$out/service.log"
k exec deploy/cache-redis-master -- redis-cli CONFIG GET maxmemory-policy > "$out/redis.log"
k exec deploy/cache-redis-master -- redis-cli LLEN pulse:history >> "$out/redis.log"
wait "$probes"
wait "$watcher"
cat "$out/steady.log" "$out/peak.log"

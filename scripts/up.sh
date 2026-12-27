#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p .run
export KUBECONFIG="$PWD/.run/kubeconfig"
for tool in kind kubectl go helm docker; do command -v "$tool" >/dev/null || { echo "Missing $tool"; exit 1; };done
docker info >/dev/null
if kind get clusters | grep -qx pulse-lab;then
  kind get kubeconfig --name pulse-lab > "$KUBECONFIG"
else
  kind create cluster --name pulse-lab --image kindest/node:v1.32.2 --config k8s/kind.yaml --kubeconfig "$KUBECONFIG" --wait 120s
fi
chmod 600 "$KUBECONFIG"
test "$(kubectl config current-context)" = kind-pulse-lab
arch=$(kubectl get nodes -o jsonpath='{.items[0].status.nodeInfo.architecture}')
CGO_ENABLED=0 GOOS=linux GOARCH="$arch" go build -trimpath -ldflags="-s -w" -o pulse ./cmd/service
go build -o .run/load ./cmd/load
docker build --platform "linux/$arch" -t pulse-lab:v2 .
images=(redis:7.4-alpine prom/prometheus:v3.3.0 prom/alertmanager:v0.28.1 registry.k8s.io/kube-state-metrics/kube-state-metrics:v2.15.0 registry.k8s.io/metrics-server/metrics-server:v0.7.2 registry.k8s.io/ingress-nginx/controller:v1.12.1 grafana/grafana:13.2.4)
for image in "${images[@]}";do docker image inspect "$image" >/dev/null 2>&1 || docker pull "$image";done
kind load docker-image --name pulse-lab pulse-lab:v2 "${images[@]}"
kubectl create namespace pulse --dry-run=client -o yaml | kubectl apply -f -
kubectl apply -f k8s/metrics-server.yaml
helm upgrade --install edge charts/ingress-nginx-4.12.1.tgz -n pulse -f k8s/ingress-values.yaml
helm upgrade --install cache charts/redis-20.11.5.tgz -n pulse -f k8s/redis-values.yaml
helm upgrade --install mon charts/prometheus-27.11.0.tgz -n pulse -f k8s/prometheus-values.yaml
kubectl -n pulse create configmap pulse-dashboards --from-file=dashboards --dry-run=client -o yaml | kubectl apply -f -
kubectl -n pulse apply -f k8s/grafana.yaml -f k8s/app.yaml
kubectl -n pulse rollout restart deploy/pulse
for name in pulse grafana cache-redis-master mon-prometheus-server edge-ingress-nginx-controller mon-kube-state-metrics;do
 kubectl -n pulse rollout status deploy/"$name" --timeout=150s
done
kubectl -n pulse rollout status statefulset/mon-alertmanager --timeout=120s
kubectl -n kube-system rollout status deploy/metrics-server --timeout=120s
kubectl -n pulse get pods
curl -fsS --retry 8 --retry-delay 2 http://127.0.0.1:18080/analyze

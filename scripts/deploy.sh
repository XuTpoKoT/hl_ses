#!/usr/bin/env bash
# Full deployment: Minikube -> image -> Go app -> HPA -> Redis -> Prometheus/Alertmanager -> Grafana.
set -euo pipefail
cd "$(dirname "$0")/.."

NS=hl-ses
MINIKUBE_DRIVER=${MINIKUBE_DRIVER:-docker}
MINIKUBE_CPUS=${MINIKUBE_CPUS:-4}
MINIKUBE_MEMORY=${MINIKUBE_MEMORY:-6144}
ENABLE_INGRESS=${ENABLE_INGRESS:-1}

echo "==> [1/8] Minikube cluster"
if ! minikube status >/dev/null 2>&1; then
  minikube start --driver="$MINIKUBE_DRIVER" --cpus="$MINIKUBE_CPUS" --memory="${MINIKUBE_MEMORY}mb"
fi
minikube addons enable metrics-server
if [[ "$ENABLE_INGRESS" == "1" ]]; then
  minikube addons enable ingress
fi

echo "==> [2/8] Build image inside Minikube"
./scripts/build-image.sh

echo "==> [3/8] Namespace and Go service"
kubectl apply -f deploy/namespace.yaml
kubectl apply -f deploy/deployment.yaml
kubectl apply -f deploy/service.yaml
kubectl apply -f deploy/hpa.yaml
kubectl apply -f deploy/pdb.yaml
if [[ "$ENABLE_INGRESS" == "1" ]]; then
  kubectl apply -f deploy/ingress.yaml
fi

echo "==> [4/8] Redis (Bitnami Helm chart, standalone)"
helm upgrade --install redis oci://registry-1.docker.io/bitnamicharts/redis \
  --version 28.3.20 \
  -n "$NS" \
  -f deploy/redis-values.yaml \
  --wait --timeout 10m

echo "==> [5/8] Prometheus + Alertmanager + kube-state-metrics"
helm repo add prometheus-community https://prometheus-community.github.io/helm-charts >/dev/null 2>&1 || true
helm repo add grafana https://grafana.github.io/helm-charts >/dev/null 2>&1 || true
helm repo update >/dev/null 2>&1 || true

helm upgrade --install prometheus prometheus-community/prometheus \
  --version 31.3.0 \
  -n "$NS" \
  -f deploy/prometheus-values.yaml \
  --wait --timeout 10m

echo "==> [6/8] Grafana dashboards ConfigMap"
kubectl create configmap hl-ses-grafana-dashboards -n "$NS" \
  --from-file=deploy/grafana/load.json \
  --from-file=deploy/grafana/anomalies.json \
  --from-file=deploy/grafana/scaling.json \
  --dry-run=client -o yaml | kubectl apply -f -

echo "==> [7/8] Grafana"
helm upgrade --install grafana grafana/grafana \
  --version 10.5.15 \
  -n "$NS" \
  -f deploy/grafana-values.yaml \
  --wait --timeout 10m

echo "==> [8/8] Rollout status"
kubectl rollout status deployment/hl-ses-go -n "$NS" --timeout=180s
kubectl get pods,hpa,svc -n "$NS"

cat <<EOF

Deployment finished.

Useful port-forwards:
  kubectl port-forward svc/hl-ses-go 8080:80 -n $NS
  kubectl port-forward svc/grafana 3000:80 -n $NS                 # admin / admin
  kubectl port-forward svc/prometheus-server 9090:80 -n $NS
  kubectl port-forward svc/prometheus-alertmanager 9093:9093 -n $NS
  kubectl port-forward deploy/hl-ses-go 6060:6060 -n $NS         # pprof

Run the in-cluster Locust job (500 RPS for 5 min):
  ./scripts/run-locust-job.sh
EOF

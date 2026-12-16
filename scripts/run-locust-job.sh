#!/usr/bin/env bash
# Runs Locust as an in-cluster Job (500 users, 1 req/s each = ~500 RPS for 5 min).
# Traffic goes through the hl-ses-go Service, so kube-proxy spreads it across replicas.
set -euo pipefail
cd "$(dirname "$0")/.."

NS=hl-ses
USERS=${USERS:-500}
SPAWN_RATE=${SPAWN_RATE:-50}
DURATION=${DURATION:-5m}
MODE=${LOCUST_MODE:-mixed}

kubectl create configmap locustfile -n "$NS" \
  --from-file=loadtest/locustfile.py \
  --dry-run=client -o yaml | kubectl apply -f -

kubectl delete job locust -n "$NS" --ignore-not-found

sed -e "s/\"500\"/\"$USERS\"/" \
    -e "s/\"50\"/\"$SPAWN_RATE\"/" \
    -e "s/\"5m\"/\"$DURATION\"/" \
    -e "s/value: \"mixed\"/value: \"$MODE\"/" \
    deploy/locust-job.yaml > /tmp/locust-job-rendered.yaml
kubectl apply -f /tmp/locust-job-rendered.yaml

echo "Locust job started: users=$USERS spawn=$SPAWN_RATE duration=$DURATION mode=$MODE"
kubectl wait --for=condition=Ready pod -l app.kubernetes.io/name=locust -n "$NS" --timeout=120s || true
echo "Streaming logs (Ctrl+C stops log streaming only; the Job keeps running):"
kubectl logs -f job/locust -n "$NS"

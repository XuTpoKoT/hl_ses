#!/usr/bin/env bash
# Builds the hl-ses-go image inside Minikube's container runtime.
# Usage: ./scripts/build-image.sh
set -euo pipefail
cd "$(dirname "$0")/.."

if ! minikube status >/dev/null 2>&1; then
  echo "Minikube is not running. Start it first: minikube start --driver=docker --cpus=4 --memory=6144"
  exit 1
fi

# Build directly into the Minikube node runtime (works with containerd and docker).
minikube image build -t hl-ses-go:1.0 .

# Alternative (docker driver only, uses the Docker daemon inside Minikube):
#   eval "$(minikube docker-env)"
#   docker build -t hl-ses-go:1.0 .

echo "Image built: hl-ses-go:1.0"
minikube image ls | grep hl-ses-go || true

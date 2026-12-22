#!/usr/bin/env bash
# Creates the benchmark cluster: kind, Strimzi + a single-node Kafka, KEDA,
# this operator, and the bench-tools image. Needs docker, kind, kubectl,
# helm and Go. Idempotent enough to re-run.
set -euo pipefail
cd "$(dirname "$0")/.."

CLUSTER=${CLUSTER:-kafka-bench}
STRIMZI_VERSION=${STRIMZI_VERSION:-0.47.0}
KEDA_VERSION=${KEDA_VERSION:-2.17.2}
NODE_IMAGE=${NODE_IMAGE:-kindest/node:v1.32.2}

if ! kind get clusters | grep -qx "$CLUSTER"; then
  kind create cluster --name "$CLUSTER" --image "$NODE_IMAGE" --wait 120s
fi
kubectl config use-context "kind-$CLUSTER"

echo "== images"
docker build -t controller:dev .
docker build -t bench-tools:dev -f Dockerfile.bench .
kind load docker-image --name "$CLUSTER" controller:dev bench-tools:dev

echo "== Strimzi $STRIMZI_VERSION"
kubectl create namespace kafka --dry-run=client -o yaml | kubectl apply -f -
curl -sSfL "https://github.com/strimzi/strimzi-kafka-operator/releases/download/${STRIMZI_VERSION}/strimzi-cluster-operator-${STRIMZI_VERSION}.yaml" \
  | sed 's/namespace: .*/namespace: kafka/' | kubectl apply -n kafka -f - >/dev/null
kubectl -n kafka rollout status deploy/strimzi-cluster-operator --timeout=300s
kubectl apply -f bench/manifests/kafka.yaml
kubectl -n kafka wait kafka/bench --for=condition=Ready --timeout=600s

echo "== KEDA $KEDA_VERSION"
helm repo add kedacore https://kedacore.github.io/charts >/dev/null
helm upgrade --install keda kedacore/keda --version "$KEDA_VERSION" -n keda --create-namespace --wait --timeout 5m >/dev/null

echo "== operator"
make deploy IMG=controller:dev >/dev/null
kubectl -n kafka-lag-autoscaler-system rollout status deploy/kafka-lag-autoscaler-controller-manager --timeout=180s

echo "== bench namespace"
kubectl apply -f bench/manifests/base.yaml
kubectl -n bench create configmap k6-scripts --from-file=bench/k6/traffic.js --dry-run=client -o yaml | kubectl apply -f -
echo "ready"

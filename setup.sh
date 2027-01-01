#!/usr/bin/env bash
# Create a kind cluster called "lab" with Strimzi, KEDA, a 3-broker Kafka and the consumer.
set -euo pipefail
cd "$(dirname "$0")"
STRIMZI=1.4.0
KEDA=2.21.2

kind get clusters | grep -qx lab || kind create cluster --config k8s/kind.yaml --wait 3m
kubectl config use-context kind-lab
docker build -t kafka-keda-lab:local app
kind load docker-image kafka-keda-lab:local --name lab

# Keep the operators off the broker nodes, so stopping one does not stop an operator too.
kubectl cordon -l lab=kafka
kubectl create namespace kafka --dry-run=client -o yaml | kubectl apply -f -
curl -sSfL "https://github.com/strimzi/strimzi-kafka-operator/releases/download/$STRIMZI/strimzi-cluster-operator-$STRIMZI.yaml" |
  sed 's/namespace: .*/namespace: kafka/' | kubectl apply --server-side --force-conflicts -n kafka -f -
kubectl apply --server-side --force-conflicts -f "https://github.com/kedacore/keda/releases/download/v$KEDA/keda-$KEDA.yaml"
kubectl rollout status -n kafka deployment/strimzi-cluster-operator --timeout=5m
kubectl rollout status -n keda deployment/keda-operator --timeout=5m
kubectl rollout status -n keda deployment/keda-metrics-apiserver --timeout=5m
kubectl uncordon -l lab=kafka

kubectl apply -n kafka -f k8s/kafka.yaml
kubectl wait -n kafka kafka/lab --for=condition=Ready --timeout=10m
kubectl wait -n kafka kafkatopic --all --for=condition=Ready --timeout=3m
kubectl apply -n kafka -f k8s/consumer.yaml
kubectl wait -n kafka scaledobject/consumer --for=condition=Ready --timeout=3m
kubectl get pods -n kafka -o wide

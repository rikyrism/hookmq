#!/usr/bin/env bash
set -euo pipefail

CLUSTER=hookmq
WITH_MONITORING=${WITH_MONITORING:-1}
CERT_MANAGER=v1.21.3
CLUSTER_OPERATOR=v2.23.3
TOPOLOGY_OPERATOR=v1.20.6
CNPG=1.31.0
KEDA=2.21.1
KPS=96.2.1

cd "$(dirname "$0")/.."

export KUBECONFIG="${HOOKMQ_KUBECONFIG:-$HOME/.kube/kind-hookmq}"
if ! kind get clusters | grep -qx "$CLUSTER"; then
  kind create cluster --config deploy/kind/cluster.yaml --kubeconfig "$KUBECONFIG"
else
  kind export kubeconfig --name "$CLUSTER" --kubeconfig "$KUBECONFIG"
fi

for c in api relay worker sink; do
  docker build -q -t "hookmq/$c:dev" --build-arg CMD="$c" .
  kind load docker-image --name "$CLUSTER" "hookmq/$c:dev"
done

kubectl apply -f "https://github.com/cert-manager/cert-manager/releases/download/$CERT_MANAGER/cert-manager.yaml"
kubectl -n cert-manager wait --for=condition=Available deploy --all --timeout=300s

kubectl apply -f "https://github.com/rabbitmq/cluster-operator/releases/download/$CLUSTER_OPERATOR/cluster-operator.yml"
kubectl apply -f "https://github.com/rabbitmq/messaging-topology-operator/releases/download/$TOPOLOGY_OPERATOR/messaging-topology-operator-with-certmanager.yaml"
kubectl apply --server-side -f "https://github.com/cloudnative-pg/cloudnative-pg/releases/download/v$CNPG/cnpg-$CNPG.yaml"
kubectl apply --server-side -f "https://github.com/kedacore/keda/releases/download/v$KEDA/keda-$KEDA.yaml"
kubectl -n rabbitmq-system wait --for=condition=Available deploy --all --timeout=300s
kubectl -n cnpg-system wait --for=condition=Available deploy --all --timeout=300s
kubectl -n keda wait --for=condition=Available deploy --all --timeout=300s

if [ "$WITH_MONITORING" = "1" ]; then
  helm repo add prometheus-community https://prometheus-community.github.io/helm-charts >/dev/null
  helm repo update prometheus-community >/dev/null
  helm upgrade --install kps prometheus-community/kube-prometheus-stack --version "$KPS" \
    -n monitoring --create-namespace -f deploy/k8s/monitoring/values.yaml --wait --timeout 10m
  base="https://raw.githubusercontent.com/rabbitmq/cluster-operator/$CLUSTER_OPERATOR/observability/prometheus/rules/rabbitmq"
  for f in cluster-alarms container-restarts file-descriptors-near-limit high-connection-churn \
    insufficient-established-erlang-distribution-links low-disk-watermark-predicted \
    no-majority-of-nodes-ready persistent-volume-missing recording-rules unroutable-messages; do
    kubectl -n monitoring apply -f "$base/$f.yml"
  done
fi

kubectl apply -k deploy/k8s/overlays/kind
[ "$WITH_MONITORING" = "1" ] && kubectl apply -k deploy/k8s/monitoring

echo "waiting for rabbitmq and postgres..."
kubectl -n hookmq wait --for=condition=AllReplicasReady rabbitmqcluster/hookmq-rabbitmq --timeout=600s
kubectl -n hookmq wait --for=condition=Ready cluster.postgresql.cnpg.io/hookmq-pg --timeout=600s
kubectl -n hookmq wait --for=condition=Ready queues.rabbitmq.com,policies.rabbitmq.com,users.rabbitmq.com,permissions.rabbitmq.com --all --timeout=300s
kubectl -n hookmq rollout restart deploy
kubectl -n hookmq rollout status deploy --timeout=300s

cat <<MSG

ready. kubeconfig: $KUBECONFIG
  export KUBECONFIG=$KUBECONFIG
  kubectl -n hookmq port-forward svc/hookmq-api 8080:80 &
  kubectl -n hookmq port-forward svc/hookmq-sink 8081:8081 &
  SINK_INTERNAL=http://hookmq-sink.hookmq.svc:8081 make e2e
MSG

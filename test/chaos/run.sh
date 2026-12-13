#!/usr/bin/env bash
set -euo pipefail

export KUBECONFIG="${HOOKMQ_KUBECONFIG:-$HOME/.kube/kind-hookmq}"
NS=hookmq
API=${API:-http://localhost:8080}
SINK=${SINK:-http://localhost:8081}
KEY=${API_KEY:-dev-key}
N=${N:-2000}
RUN=$(date +%s)
kc() { kubectl -n "$NS" "$@"; }

kc set env deploy/hookmq-sink SINK_FAIL_RATE=0 >/dev/null
kc rollout status deploy/hookmq-sink --timeout=120s >/dev/null
trap 'kc set env deploy/hookmq-sink SINK_FAIL_RATE=0.2 >/dev/null' EXIT
curl -fsS -X POST "$SINK/reset" >/dev/null
ep=$(curl -fsS -X POST "$API/v1/endpoints" -H "Authorization: Bearer $KEY" \
  -d "{\"url\":\"http://hookmq-sink.$NS.svc:8081/hook\",\"event_types\":[\"chaos.$RUN\"]}")
curl -fsS -X PUT "$SINK/secret" --data "$(echo "$ep" | jq -r .secret)" >/dev/null

post() {
  for i in $(seq "$1" "$2"); do
    curl -fsS -o /dev/null --retry 5 --retry-all-errors -X POST "$API/v1/events" -H "Authorization: Bearer $KEY" \
      -H "Idempotency-Key: chaos-$RUN-$i" -d "{\"event_type\":\"chaos.$RUN\",\"payload\":{\"n\":$i}}"
  done
}

echo "posting $N events while breaking things"
post 1 $((N / 4))
echo "kill one rabbitmq pod"; kc delete pod hookmq-rabbitmq-server-1 --wait=false
post $((N / 4 + 1)) $((N / 2))
echo "kill all workers"; kc delete pod -l app.kubernetes.io/name=hookmq-worker --wait=false
post $((N / 2 + 1)) $((3 * N / 4))
echo "kill relays"; kc delete pod -l app.kubernetes.io/name=hookmq-relay --wait=false
post $((3 * N / 4 + 1)) "$N"

echo "waiting for every event to arrive"
for _ in $(seq 1 600); do
  stats=$(curl -fsS "$SINK/stats" || echo '{"unique":0}')
  if [ "$(echo "$stats" | jq .unique)" -ge "$N" ]; then
    echo "ok: $stats"
    exit 0
  fi
  sleep 1
done
echo "lost events: $stats"
exit 1

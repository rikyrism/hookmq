#!/usr/bin/env bash
set -euo pipefail

API=${API:-http://localhost:8080}
SINK=${SINK:-http://localhost:8081}
SINK_INTERNAL=${SINK_INTERNAL:-http://sink:8081}
KEY=${API_KEY:-dev-key}
N=${N:-100}
TIMEOUT=${TIMEOUT:-120}
RUN=$(date +%s)

curl -fsS -X POST "$SINK/reset" >/dev/null
ep=$(curl -fsS -X POST "$API/v1/endpoints" -H "Authorization: Bearer $KEY" \
  -d "{\"url\":\"$SINK_INTERNAL/hook\",\"event_types\":[\"e2e.$RUN\"]}")
secret=$(echo "$ep" | jq -r .secret)
curl -fsS -X PUT "$SINK/secret" --data "$secret" >/dev/null

for i in $(seq 1 "$N"); do
  curl -fsS -o /dev/null -X POST "$API/v1/events" -H "Authorization: Bearer $KEY" \
    -H "Idempotency-Key: e2e-$RUN-$i" -d "{\"event_type\":\"e2e.$RUN\",\"payload\":{\"n\":$i}}"
done
echo "posted $N events"

for _ in $(seq 1 "$TIMEOUT"); do
  stats=$(curl -fsS "$SINK/stats")
  unique=$(echo "$stats" | jq .unique)
  if [ "$unique" -ge "$N" ]; then
    echo "ok: $stats"
    [ "$(echo "$stats" | jq .bad_signature)" -eq 0 ] || { echo "bad signatures"; exit 1; }
    exit 0
  fi
  sleep 1
done
echo "timeout: $stats"
exit 1

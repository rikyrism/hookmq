# hookmq

A webhook delivery service built to learn RabbitMQ properly: not just
publish/consume, but the parts that matter in production.

You send it events over HTTP. It signs them, delivers them to subscriber
URLs, retries with exponential backoff, dead-letters what keeps failing, and
lets you replay. No event is lost when a broker node, worker or relay dies.

## What it covers

| Topic | Where |
|---|---|
| Quorum queues, no classic mirroring (removed in 4.0) | [ADR 001](docs/adr/001-quorum-queues.md) |
| Transactional outbox, no dual writes | [ADR 002](docs/adr/002-transactional-outbox.md) |
| Native delayed retries with `x-opt-delivery-time` (RabbitMQ 4.4) | [ADR 003](docs/adr/003-retry-via-delivery-time.md) |
| Publisher confirms, manual ack, `delivery-limit`, at-least-once dead-lettering | [ADR 004](docs/adr/004-at-least-once.md) |
| Standard Webhooks signatures | [ADR 005](docs/adr/005-standard-webhooks.md) |
| Reconnect handling with amqp091-go | [ADR 007](docs/adr/007-go-amqp091.md) |
| Cluster Operator, Topology Operator, KEDA, Prometheus on Kubernetes | [ADR 008](docs/adr/008-kubernetes-operators.md) |

## Architecture

```mermaid
flowchart LR
  client -->|POST /v1/events| api
  api -->|one transaction| pg[(Postgres<br/>messages, deliveries, outbox)]
  relay -->|claim outbox<br/>SKIP LOCKED| pg
  relay -->|publish + confirm| ex{{webhooks}}
  ex --> q[[webhooks.deliveries<br/>quorum]]
  q --> worker
  worker -->|signed POST| endpoint[subscriber]
  worker -->|retry: republish with<br/>x-opt-delivery-time| ex
  worker -->|exhausted: reject| dlx{{webhooks.dlx}}
  dlx --> dead[[webhooks.dead<br/>quorum]]
```

- **api**: registers endpoints and accepts events. It writes to Postgres only, never to RabbitMQ.
- **relay**: publishes outbox rows with publisher confirms.
- **worker**: delivers, records each attempt, and schedules retries or dead-letters.
- **sink**: a test receiver that fails on purpose, used by e2e and chaos tests.

## Quick start

Needs Docker, Go 1.26 and `jq`.

```sh
make up      # rabbitmq 4.4, postgres, api, relay, 2 workers, sink
make e2e     # 100 events against a sink that fails 20% of the time
```

Management UI: http://localhost:15672 (admin / admin).

```sh
# register an endpoint
curl -s localhost:8080/v1/endpoints -H 'Authorization: Bearer dev-key' \
  -d '{"url":"http://sink:8081/hook","event_types":["order.paid"]}'

# send an event
curl -s localhost:8080/v1/events -H 'Authorization: Bearer dev-key' \
  -H 'Idempotency-Key: order-1' \
  -d '{"event_type":"order.paid","payload":{"order_id":1}}'

# inspect a delivery
curl -s localhost:8080/v1/deliveries/<delivery_id> -H 'Authorization: Bearer dev-key'
```

## API

| Method | Path | Notes |
|---|---|---|
| POST | `/v1/endpoints` | `{url, event_types[]}`. The response holds the signing `secret`, shown only once. |
| GET / PATCH | `/v1/endpoints/{id}` | PATCH takes `{status: enabled\|disabled}` |
| POST | `/v1/events` | Needs the `Idempotency-Key` header. The same key returns the same result with 200. |
| GET | `/v1/deliveries/{id}` | Status plus every attempt |
| POST | `/v1/deliveries/{id}/replay` | Only for `failed` or `cancelled` deliveries |

## Delivery guarantees

- **At-least-once.** A worker can crash after the receiver answered 2xx but before the ack. The receiver then gets the same `webhook-id` again, so dedupe on it.
- **Retries:** `5s, 5m, 30m, 2h, 5h, 10h, 10h, 10h` with ±10% jitter, which is 9 attempts over about 37h. `Retry-After` is honoured. Set your own schedule with `RETRY_SCHEDULE`.
- **2xx** = delivered. **410** = endpoint disabled. Anything else, including 3xx, timeouts and connection errors, is retried. Redirects are never followed.
- **SSRF guard:** endpoints that resolve to private, loopback, link-local or metadata IPs are refused at dial time.

## Verifying signatures

The headers follow [Standard Webhooks](https://www.standardwebhooks.com/), so any of its libraries works:

```go
wh, _ := standardwebhooks.NewWebhook(secret)
err := wh.Verify(body, r.Header)
```

## Failure scenarios

| What breaks | What happens | Proven by |
|---|---|---|
| Broker down while events come in | The API keeps accepting, rows wait in the outbox, and the relay drains them when the broker is back | `internal/relay` test (container paused) |
| Connection dropped | Publisher and consumer reconnect with backoff, and unacked messages are redelivered | `internal/broker` TestReconnect |
| Worker dies after a 2xx, before the ack | Redelivered, and the receiver sees the same `webhook-id` twice | `internal/worker` crash test |
| Endpoint keeps failing | Retries until the schedule runs out, then `failed` + `webhooks.dead` | `internal/worker` exhausted test |
| Endpoint disabled during a delayed retry | Cancelled on pickup, no HTTP call | `internal/worker` test |
| Poison message keeps being requeued | Dead-lettered after `delivery-limit` (20) | `internal/broker` test |
| Broker pod, workers or relays killed under load (k8s) | Every accepted event is delivered (sink set to never fail, so a missing event means a lost one) | `make chaos`, [results](docs/results/chaos.md) |

## Kubernetes

```sh
make kind-up    # kind cluster with 3 zones, operators, KEDA, monitoring
                # WITH_MONITORING=0 make kind-up on small machines
export KUBECONFIG=~/.kube/kind-hookmq
```

The kind cluster uses its own kubeconfig file and leaves `~/.kube/config` alone.
Give Docker at least 8 GB of memory. With 4 GB the kind API server starts timing out.

What gets deployed (`deploy/k8s`):

- `RabbitmqCluster`: 3 replicas spread across zones, with a PDB
- Topology Operator CRs: exchanges, quorum queues, bindings, policies, least-privilege users and permissions
- CloudNativePG for Postgres
- KEDA scales workers on queue depth. Delayed retries are not counted, so a retry backlog does not trigger a scale-up.
- NetworkPolicies on the broker and the database
- ServiceMonitor, PodMonitor, the upstream RabbitMQ alert rules, the app's alerts, and Grafana dashboards

Then, with port-forwards to the api (8080) and sink (8081):

```sh
make chaos      # kills a broker pod, all workers and the relays while posting events
k6 run test/load/k6.js
```

Alerts and what to do about them: [docs/runbook.md](docs/runbook.md).

## Development

```sh
make test               # unit tests
make test-integration   # spins up RabbitMQ and Postgres with testcontainers
```

## License

MIT

# hookmq — design

A self-hostable webhook delivery service built on RabbitMQ 4.4 quorum queues.
Producers submit events over HTTP; the service signs them per the Standard
Webhooks spec and delivers them to subscriber endpoints with at-least-once
semantics, exponential backoff, dead-lettering and replay.

Researched 2026-12-13 against RabbitMQ 4.4.1 docs, Standard Webhooks v1.0.0,
and amqp091-go.

## Goals

- No event accepted by the API is ever lost: not on broker restart, node loss,
  worker crash or a failed HTTP call.
- Delivery is at-least-once; receivers dedupe on `webhook-id`.
- Operable: one command for local run, declarative K8s deployment, metrics,
  alerts, autoscaling, documented failure behaviour backed by a chaos test.

## Non-goals (v1)

Multi-tenancy/auth beyond a single static API key, a UI, ordering guarantees
per endpoint, fan-out to non-HTTP sinks, AMQP 1.0 client.

## Architecture

```
client ──HTTP──▶ api ──tx──▶ Postgres (messages, deliveries, outbox)
                                 │
                       relay (outbox poller, SKIP LOCKED)
                                 │ publish + confirm
                                 ▼
          exchange "webhooks" (direct) ──▶ quorum queue "webhooks.deliveries"
                                 ▲                   │  consume (manual ack, prefetch)
       republish with            │                   ▼
       x-opt-delivery-time ──────┴──────────── worker ──HTTPS──▶ subscriber
                                                     │ reject(requeue=false)
                                                     ▼
          DLX "webhooks.dlx" ──▶ quorum queue "webhooks.dead"
```

Three binaries from one Go module: `api`, `relay`, `worker`. Plus `sink`, a
test receiver with configurable failure rate, used by the e2e and chaos tests.

## Key decisions (each gets an ADR)

| # | Decision | Why |
|---|----------|-----|
| ADR-001 | **Quorum queues only**, replication 3 | Classic mirroring was removed in 4.0; QQ are the replicated queue type. |
| ADR-002 | **Transactional outbox** (Postgres) + relay | Avoids the dual write between DB and broker; API never talks to RabbitMQ. |
| ADR-003 | **Retry via republish with `x-opt-delivery-time`** (RabbitMQ 4.4 native delayed delivery on quorum queues) | Needs no plugin and no per-tier TTL queues. The built-in QQ `delayed-retry` (4.3) is linear (`min*delivery_count`, capped), but webhooks need exponential delays spanning hours. `rabbitmq-delayed-message-exchange` is archived and unreplicated. **Fallback** if the Task 1 spike fails: TTL tier queues + DLX. |
| ADR-004 | **Publisher confirms + manual ack**, `delivery-limit` 20 (default) as a poison guard, `dead-letter-strategy=at-least-once` + `overflow=reject-publish` + `max-length` | These settings give at-least-once delivery end to end. At-least-once dead-lettering only works with `reject-publish`. |
| ADR-005 | **Standard Webhooks v1** signatures (`v1`, HMAC-SHA256, `whsec_` secrets) | Receivers can verify with existing libraries. |
| ADR-006 | **Postgres is the source of truth** for delivery state; queue messages carry IDs only | Enables replay, history API, endpoint disable mid-retry; small messages. |
| ADR-007 | **Go + amqp091-go**, own reconnect loop | Mature 0-9-1 client; its built-in recovery is experimental, so we own reconnect + re-enable confirms per channel. |
| ADR-008 | **K8s via RabbitMQ Cluster Operator + Messaging Topology Operator** | Brokers and topology (queues, policies, users, permissions) are declared as CRs. |

## Broker topology

| Object | Settings |
|---|---|
| exchange `webhooks` | direct, durable |
| queue `webhooks.deliveries` | quorum; bound with routing key `delivery` |
| exchange `webhooks.dlx` | direct, durable |
| queue `webhooks.dead` | quorum; bound with routing key `delivery` |
| policy `webhooks-deliveries` (pattern `^webhooks\.deliveries$`) | `dead-letter-exchange=webhooks.dlx`, `dead-letter-strategy=at-least-once`, `overflow=reject-publish`, `max-length=1000000`, `delivery-limit=20` |
| policy `webhooks-dead` | `max-length=1000000`, `overflow=reject-publish` |

Settings go in policies, not queue arguments, so ops can change them without
redeclaring queues. In Go, the code declares only the queue type
(`x-queue-type=quorum`). In K8s, Topology Operator CRs own everything.

Users: `relay` (write to `webhooks`), `worker` (read `webhooks.deliveries`,
write `webhooks` and `webhooks.dlx`). The `guest` user does not exist.

## Message contract (queue body, JSON, content-type application/json)

```json
{"delivery_id": "dlv_01J...", "attempt": 1}
```
AMQP properties: `message_id` = delivery_id + "/" + attempt, `delivery_mode=2`,
header `x-opt-delivery-time` (int64 ms) on retries only.

## Delivery semantics

Request: `POST <endpoint.url>` with the raw payload. Headers: `content-type:
application/json`, `webhook-id` (= message id, stable across retries and
endpoints), `webhook-timestamp` (unix s), `webhook-signature: v1,<b64>`.
Request timeout 15 s; redirects are not followed.

Response classification:

| Outcome | Action |
|---|---|
| 2xx | success → mark delivered, ack |
| 410 | disable endpoint → mark failed, ack (no DLQ) |
| 3xx, 408, 429, 5xx, timeout, connection error | retryable |
| other 4xx | retryable (the receiver might be mid-deploy), per Standard Webhooks "retry until success" |
| endpoint disabled or deleted when job is picked up | mark cancelled, ack |

Retry: if `attempt < len(schedule)+1`, republish attempt+1 with
`deliver_at = now + max(schedule[attempt-1] ± 10% jitter, Retry-After)`, wait
for the confirm, **then** ack the original. If the schedule is exhausted, mark
failed and `basic.reject(requeue=false)` so the message dead-letters.

Default schedule (gaps between attempts), configurable via `RETRY_SCHEDULE`:
`5s,5m,30m,2h,5h,10h,10h,10h` (9 attempts, ~37.5 h). Tests and the demo use a
compressed schedule such as `1s,2s,4s`.

## Safety

- **SSRF guard:** the endpoint URL must be https (http only with
  `ALLOW_INSECURE_ENDPOINTS=true` for local). The host must resolve only to
  public IPs; this is re-checked at dial time (custom `net.Dialer.Control`),
  which blocks loopback, RFC1918, link-local incl. 169.254.169.254, CGNAT,
  ULA and multicast.
- Payload ≤ 256 KiB; API key via `Authorization: Bearer`.
- Response bodies are read up to 4 KiB, for logs only.

## API (v1)

| Method | Path | Notes |
|---|---|---|
| POST | /v1/endpoints | `{url, event_types[]}` → `{id, secret}`; the secret is returned only once |
| PATCH | /v1/endpoints/{id} | `{status: enabled\|disabled}` |
| POST | /v1/events | `{event_type, payload}` + header `Idempotency-Key` (required) → `{message_id, deliveries}`; same key → same response, 200 |
| GET | /v1/deliveries/{id} | status + attempts |
| POST | /v1/deliveries/{id}/replay | allowed for failed/cancelled; resets attempt to 1 and enqueues via outbox |
| GET | /healthz, /readyz, /metrics | |

## Observability

App metrics (Prometheus): `webhook_delivery_attempts_total{result}`,
`webhook_delivery_duration_seconds` (histogram),
`webhook_outbox_pending` (gauge), `webhook_outbox_lag_seconds`,
`webhook_publish_confirm_failures_total`. Broker metrics come from the
`rabbitmq_prometheus` plugin together with the official Grafana dashboards and
the `rules/rabbitmq` alert rules from the cluster-operator repo.

## Production checklist applied

Durable local SSD PVCs, sized up generously; `disk_free_limit` set well above
the 50 MB default; 3 nodes spread across zones; a PDB; NetworkPolicy that
admits only app pods + Prometheus + operators; no guest user; a separate user
per service; TLS to the broker (optional overlay); consumer prefetch is
bounded; KEDA scales workers on queue depth (ready messages only, excluding
delayed).

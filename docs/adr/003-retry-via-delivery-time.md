# 003: Retries via native delayed delivery

Status: accepted

## Context

Webhook retries need exponential backoff that spans hours (Standard Webhooks suggests up to days). The options were:

| Option | Problem |
|---|---|
| `rabbitmq-delayed-message-exchange` plugin | Archived and deprecated, not replicated, built on Mnesia (removed in 4.3) |
| Quorum queue `delayed-retry` (4.3) | Linear: `min(delayed-retry-min * delivery_count, delayed-retry-max)` |
| TTL tier queues + DLX | Works, but needs one queue per delay tier and is more moving parts |
| `x-opt-delivery-time` on quorum queues (4.4) | Must be verified over AMQP 0-9-1 |

## Decision

The worker publishes the next attempt with header `x-opt-delivery-time` (absolute Unix ms, type `long`) and waits for the confirm. Only then does it ack the current message.

## Evidence (spike/delayed_test.go, RabbitMQ 4.4)

- A message published with `now + 3s` is not delivered within 2s and is delivered within 6s.
- A message published with `now + 24h` is held. `queue.purge` removes it (count 1), so it is stored.
- A delayed message survives a broker restart.
- Delayed messages are **not** counted in `messages` / `messages_ready`, either by `queue.declare` passive or by the management API. KEDA's `QueueLength` therefore scales on deliverable work only, which is what we want. It also means you cannot see the retry backlog from the queue depth. The `deliveries` table (status `pending`) is the source of truth for it.

## Fallback

If a future version breaks this, switch to per-tier quorum queues `webhooks.retry.<n>` with `message-ttl` and a DLX back to `webhooks`, using at-least-once dead-lettering.

Sources: [RabbitMQ 4.4 highlights](https://www.rabbitmq.com/blog/2026/10/20/rabbitmq-4.4-release), [RabbitMQ 4.3 highlights](https://www.rabbitmq.com/blog/2026/04/23/rabbitmq-4.3-release), [CloudAMQP on the delayed exchange](https://www.cloudamqp.com/blog/how-to-avoid-the-pitfalls-of-the-delayed-message-exchange.html)

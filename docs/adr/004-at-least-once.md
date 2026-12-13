# 004: At-least-once end to end

Status: accepted

## Decision

- Publishers use confirms and `mandatory=true`. A nack, an unroutable return or a closed channel counts as a failure.
- Consumers use manual ack with a bounded prefetch (default 20).
- Retry order: publish the next attempt, wait for the confirm, then ack. Never ack first.
- `webhooks.deliveries` policy: `delivery-limit=20` (the 4.x default, set explicitly), `dead-letter-exchange=webhooks.dlx`, `dead-letter-strategy=at-least-once`, `overflow=reject-publish`, `max-length=1000000`. At-least-once dead-lettering requires `reject-publish`; with the default `drop-head` it silently falls back to at-most-once.
- Poison messages are requeued with `basic.reject(requeue=true)`, not `basic.nack`. Since 4.3 `nack` does not increment `delivery-count`, so it would never hit the limit.

## Consequences

Duplicates are possible, for example after a crash between a 2xx and the ack. Receivers must dedupe on `webhook-id`. The worker integration test covers this case.

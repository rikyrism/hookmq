# 006: Postgres is the source of truth

Status: accepted

## Decision

Queue messages carry only `{delivery_id, attempt}`. The worker loads the payload, endpoint and current delivery state from Postgres on every attempt.

## Consequences

- Disabling an endpoint takes effect on the next attempt, even for messages already delayed in the broker.
- Replay, delivery history and stale or duplicate detection all work from one place.
- There is one extra DB read per attempt, which is cheap compared to an HTTP call.

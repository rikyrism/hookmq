# 002: Transactional outbox

Status: accepted

## Context

If the API wrote to Postgres and then published to RabbitMQ, a crash between the two steps would either lose the event or publish an event that was never stored.

## Decision

The API writes the message, its deliveries and one outbox row per delivery in a single Postgres transaction, and never talks to RabbitMQ. A separate relay claims outbox rows with `FOR UPDATE SKIP LOCKED`, publishes them with publisher confirms, and marks only confirmed rows as published.

## Consequences

- The API stays up while the broker is down. Events queue in the outbox, and `webhook_outbox_lag_seconds` shows it.
- Several relays can run at once, and each row is claimed once.
- If the relay crashes after a confirm but before its commit, the row is published again. That duplicate is harmless because delivery is at-least-once (ADR 004).

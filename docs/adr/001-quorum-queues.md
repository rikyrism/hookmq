# 001: Quorum queues only

Status: accepted

## Context

Classic queue mirroring was removed in RabbitMQ 4.0. In 4.x, quorum queues and streams are the only replicated queue types. Quorum queues are Raft-based, durable, and built for "a message must not be lost" workloads.

## Decision

Every queue is a quorum queue (`x-queue-type: quorum`) with the default replication factor (3 on a 3-node cluster). There are no classic queues and no message priorities.

## Consequences

- One node can be lost without losing data or availability. Two nodes lost means no majority, and the queue becomes unavailable until a node returns.
- Quorum queues need fast, durable disks and more memory than classic queues. Overprovision disks, as the production checklist says.
- Quorum queues give us `delivery-limit`, at-least-once dead-lettering and native delayed delivery (ADR 003).

Sources: [quorum queues](https://www.rabbitmq.com/docs/quorum-queues), [production checklist](https://www.rabbitmq.com/docs/production-checklist), [4.0 release notes](https://github.com/rabbitmq/rabbitmq-server/releases/tag/v4.0.1)

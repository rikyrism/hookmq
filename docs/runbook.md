# Runbook

## WebhookOutboxLagHigh

Outbox rows are older than 60s, so events are accepted but not reaching RabbitMQ.

1. Relay logs: `kubectl -n hookmq logs deploy/hookmq-relay`
2. Broker health: `kubectl -n hookmq exec hookmq-rabbitmq-server-0 -- rabbitmq-diagnostics check_running`
3. Memory or disk alarms block publishers: `rabbitmq-diagnostics alarms`
4. The relay recovers on its own once the broker accepts publishes. Nothing is lost while rows are pending.

## WebhookDeadLetterGrowing

Deliveries exhausted every retry and landed in `webhooks.dead`.

1. Find them: `SELECT id, endpoint_id, last_status_code, last_error FROM deliveries WHERE status = 'failed' ORDER BY updated_at DESC LIMIT 50;`
2. Fix the endpoint, then replay each one: `curl -X POST $API/v1/deliveries/<id>/replay -H "Authorization: Bearer $KEY"`
3. The DB is the source of truth. Once the replays are done, purge the dead queue: `rabbitmqctl purge_queue webhooks.dead`

## WebhookDeliveryFailureRatioHigh

More than half of attempts fail. This is usually one large endpoint being down, not hookmq itself.

1. Find the endpoints that are failing: `SELECT endpoint_id, count(*) FROM deliveries WHERE status = 'pending' AND attempts > 1 GROUP BY 1 ORDER BY 2 DESC;`
2. If an endpoint is gone for good, disable it: `PATCH /v1/endpoints/<id> {"status":"disabled"}`. Delayed retries for it are cancelled on pickup.

## WebhookPublishConfirmFailures

The broker nacks or returns publishes.

1. Unroutable: check that the `webhooks` exchange and its binding exist (`kubectl -n hookmq get exchanges,bindings`)
2. `reject-publish`: the queue reached `max-length`, so workers are not keeping up. Check KEDA (`kubectl -n hookmq get scaledobject`) and worker logs.

## Rolling upgrade of RabbitMQ

1. Check that no queue would lose its majority: `rabbitmq-queues check_if_node_is_quorum_critical` on each node
2. Change `spec.image` on the `RabbitmqCluster`. The operator restarts one pod at a time, and the PDB allows one unavailable pod.
3. Watch `rabbitmq-diagnostics check_running` and the quorum queue dashboard until all members are back.

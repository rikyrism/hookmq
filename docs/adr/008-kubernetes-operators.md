# 008: Kubernetes with the RabbitMQ operators

Status: accepted

## Decision

- The cluster runs as `RabbitmqCluster` with 3 replicas, spread across zones, plus a PDB with `maxUnavailable: 1`.
- Exchanges, queues, bindings, policies, users and permissions are Messaging Topology Operator CRs. The apps run with `DECLARE_TOPOLOGY=false` and least-privilege users (relay can only write `webhooks`, and the worker can only read `webhooks.deliveries` and write `webhooks` and `webhooks.dlx`).
- Postgres runs on CloudNativePG.
- KEDA scales workers on `webhooks.deliveries` queue length through the management API, using a `monitoring`-tagged user. Delayed retries are not counted (ADR 003), so a large retry backlog does not scale workers up for nothing.
- NetworkPolicies limit broker ingress to app pods (5672), operators and KEDA (15672), Prometheus (15692) and inter-node traffic.
- Monitoring uses kube-prometheus-stack with the upstream RabbitMQ rules and dashboards, plus the app's alerts.

Sources: [operator overview](https://www.rabbitmq.com/kubernetes/operator/operator-overview), [operator monitoring](https://www.rabbitmq.com/kubernetes/operator/operator-monitoring.html)

# Chaos run (kind, 2026-12-13)

Setup: kind with 3 zones, RabbitMQ 4.4 (3 nodes), 2 relays, 2 workers. The sink failed 20% of requests. Retry schedule `1s,2s,4s,8s`, which allows 5 attempts.

400 events were posted while the script:

1. deleted `hookmq-rabbitmq-server-1` after 100 events
2. deleted all worker pods after 200 events
3. deleted all relay pods after 300 events

Result, from Postgres after the run:

| Status | Count |
|---|---|
| delivered | 399 |
| failed | 1 (5 attempts, all 503 from the sink, then dead-lettered) |
| outbox pending | 0 |

The sink received 399 unique events, with 0 duplicates and 0 bad signatures. Every accepted event reached a terminal state, and none were lost.

The single failure was expected. With a 20% failure rate and 5 attempts, an event fails every attempt with probability 0.2^5 = 0.032%, which is about a 12% chance across 400 events. Since then, `test/chaos/run.sh` sets the sink failure rate to 0 during the run, so any missing event means a lost one.

Note: the run was done on a 4 GB Docker VM, which was too small. The kind API server and Docker stalled for several minutes during the run. Delivery still recovered on its own once they came back.

# ADR 0002: Kafka, with retry topics and a dead-letter table

**Status:** accepted

## Context

The hub needs a broker between the producers and itself. The realistic options were Kafka and RabbitMQ.

## Decision

Kafka (KRaft, single node locally), because:

- Debezium publishes to Kafka natively, through Kafka Connect.
- Events are kept after they are read, so a new consumer, or the hub after a bug fix, can re-read them.
- Per-key ordering comes from partitioning by flat or reservation id.

Failures are handled with Spring Kafka's `@RetryableTopic`:

- 4 attempts in total, with retries after 10 s, 1 min and 5 min on separate retry topics, so a slow
  retry does not block the partition.
- Events that break the contract (`InvalidEventException`) or reference something that does not exist
  (`PermanentFailureException`) skip the retries and go straight to the dead-letter topic.
- The dead-letter handler stores the event in Postgres with the reason. `POST /admin/dead-letters/{id}/replay`
  publishes it again to its original topic once the cause is fixed.

## Consequences

- RabbitMQ would have given per-message delayed retries with less setup. The retry topics give the same
  result, at the cost of six extra topics.
- A single local broker has no replication: it shows the design, not production durability.

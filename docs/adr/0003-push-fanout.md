# ADR 0003: Push fan-out across hub instances through a Kafka topic

**Status:** accepted

## Context

A browser keeps its WebSocket open to one hub instance. The instance that processes an event (the one
that owns its partition) is often not the instance the recipient is connected to.

## Decision

- The instance that handles an event publishes each push to `notifications.push`.
- Every instance reads that topic in its own consumer group (`notification-hub-push-<random id>`,
  starting from the latest offset), so every instance sees every push.
- Each instance forwards the push to its own STOMP sessions for that user (`flat:<id>` or
  `gatekeeper:<id>`) and drops the rest.

## Consequences

- No sticky sessions or shared session store are needed, and instances can be added freely.
- Every instance reads every push. That is fine at this scale; at much larger scale, routing by user
  (a session registry, or a topic partitioned by user) would be needed.
- A user who is offline when the push arrives misses it: pushes are live alerts, not a mailbox. The
  delivery log in Postgres still records that it was sent.

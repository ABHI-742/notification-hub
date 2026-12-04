# ADR 0001: Producers publish through a transactional outbox read by Debezium

**Status:** accepted

## Context

visitormanagement and flighbooker need to tell other systems that something happened (a visit was
created, a flight was booked). Sending to Kafka straight from the request has the dual-write problem:
the database commit and the Kafka send can each fail on their own, so an event can be lost (commit, then
the send fails) or invented (send, then the commit rolls back).

flighbooker already solved this for one case: an `itinerary_outbox` table and a scheduled worker that
polled it, built the PDF and sent the email over SMTP. That works, but every new kind of notification
would need its own table and worker inside the business service, and polling adds load and latency.

## Decision

- Each producer has one `outbox_event` table. The service writes the event row in the same transaction as
  the business change (`Propagation.MANDATORY`, so the event cannot be written outside one).
- Debezium's MySQL connector reads the table from the binlog, and its Outbox Event Router publishes each
  row to Kafka (`visit.events`, `flight.events`), keyed by `message_key` (flat id or reservation id), so
  events for one flat or reservation stay in order on one partition.
- The payload is a versioned JSON envelope, checked against JSON Schemas that live in notification-hub.
  Producers keep a copy of the schemas and test every event they write against them.
- Old outbox rows are deleted after 7 days by a ShedLock-guarded task.

## Consequences

- Producers have no Kafka client, no SMTP settings and no retry logic for notifications.
- An event exists if and only if its business change committed. Tests in both producers check this,
  including that a failed transaction writes neither.
- Delivery is at least once (Debezium can republish after a restart), so the consumer must be
  idempotent (see the `processed_event` table).
- The pipeline has more moving parts: Kafka Connect, the binlog, a connector per database. MySQL needs
  row-based binlogs and a replication user.
- flighbooker's old `itinerary_outbox` table is kept but no longer used; rows still pending when V3 runs
  are not emailed.

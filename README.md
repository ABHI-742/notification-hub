# Notification Hub

An event-driven notification service shared by two existing apps. [visitormanagement](https://github.com/ABHI-742/visitormanagement) (gated-community visits) and [flighbooker](https://github.com/ABHI-742/flighbooker) (flight bookings) write events to a transactional outbox. Debezium streams the outbox from the MySQL binlog into Kafka. The hub validates each event against a JSON Schema contract, then decides who to tell and how. Residents and gatekeepers get live WebSocket alerts; passengers get emails with their PDF itinerary attached. Failures are retried, dead-lettered and replayable.

![A resident's browser receiving a live alert](docs/images/live-alert.jpg)

*A gatekeeper registered a visit through visitormanagement's API; the resident's browser showed it a moment later. Captured from the full Compose stack on 2026-12-04.*

## Features

- **Change data capture, not dual writes:** producers only insert an outbox row in their own transaction; Debezium's Outbox Event Router publishes it to `visit.events` or `flight.events`
- **Contracts:** a versioned JSON envelope plus one JSON Schema per event type (draft 2020-12, formats checked). Producers test their events against copies of the same schemas
- **Routing:** visit created → push to the flat; approved or rejected → push to the gatekeeper; expired → both; booking confirmed → email with the itinerary PDF; checked in → email
- **WebSocket (STOMP) push** authenticated with short-lived RS256 tokens issued by visitormanagement; each user can only subscribe to their own queue
- **Push across instances:** the instance that handles an event publishes the push to a Kafka topic that every instance reads, and each forwards it to its own connections
- **Idempotent:** an event handled once is skipped on redelivery, and each delivery (event, channel, recipient) is sent at most once even when the event is retried after a partial failure
- **Retries without blocking:** retry topics after 10 s, 1 min and 5 min, then a dead-letter topic; broken contracts and permanent errors skip the retries
- **Dead letters you can act on:** stored in Postgres with the reason; an admin API lists them and replays one onto its original topic
- **Delivery log:** `GET /admin/deliveries?eventId=...` shows what was sent to whom, how many attempts it took and the last error
- **Observability:** Prometheus metrics for events by type and outcome, deliveries by channel and outcome, dead letters, and event lag (time from the producer's commit to the hub handling it); the producer's request ID and the event ID on every log line
- **One command:** `docker compose up -d --build` starts Kafka, Kafka Connect with Debezium, Postgres, Mailpit, the hub and both producer apps with their databases

## Architecture

```mermaid
flowchart LR
    subgraph VM["visitormanagement"]
        VAPI[API] -->|"visit + event,<br/>one transaction"| VDB[(MySQL<br/>outbox_event)]
        JWKS["/.well-known/jwks.json"]
    end
    subgraph FB["flighbooker"]
        FAPI[App] -->|"booking + event,<br/>one transaction"| FDB[(MySQL<br/>outbox_event)]
        PDF["/internal/.../itinerary.pdf"]
    end
    VDB -->|binlog| DBZ[Kafka Connect<br/>Debezium + Outbox Router]
    FDB -->|binlog| DBZ
    DBZ --> VT[(visit.events)]
    DBZ --> FT[(flight.events)]
    subgraph HUB["notification-hub (any number of instances)"]
        C[EventConsumer<br/>schema check, idempotency]
        R[Router]
        E[EmailSender]
        P[PushSender]
        F[PushFanout<br/>own consumer group]
        WS[STOMP /ws]
        ADM[Admin API]
    end
    VT --> C
    FT --> C
    C -.->|failures| RT[(retry topics<br/>10 s, 1 min, 5 min)] -.-> C
    RT -.->|"exhausted / permanent"| DLT[(dead-letter topic)] --> PG
    C --> R
    R --> E -->|SMTP| MAIL[(Mailpit)]
    E -->|X-Service-Token| PDF
    R --> P --> PT[(notifications.push)] --> F --> WS
    WS -->|verify token| JWKS
    C --> PG[(Postgres<br/>processed_event, delivery,<br/>dead_letter)]
    ADM --> PG
    ADM -.->|replay| VT
    B([Browser]) <-->|WebSocket| WS
```

What happens when a gatekeeper registers a visit:

1. visitormanagement saves the visit and a `visit.created` outbox row in one transaction.
2. Debezium reads the committed row from the binlog and publishes the payload to `visit.events`, keyed by flat id.
3. A hub instance takes the event and checks it against the envelope and `visit.created.v1` schemas. If the event id is already in `processed_event`, it stops there.
4. The router turns the event into one push for `flat:<id>`. A `delivery` row records it, and the push goes to `notifications.push`.
5. Every hub instance reads that topic; the one holding the resident's WebSocket sends it to `/user/queue/notifications`.

## Event contract

```json
{
  "eventId": "8a3c...",
  "type": "visit.created",
  "version": 1,
  "occurredAt": "2026-12-04T19:17:48.123Z",
  "source": "visitormanagement",
  "aggregateId": "42",
  "requestId": "b0f1...",
  "data": { "visitId": 42, "flatId": 1, "flatNumber": "A-101", "visitorName": "Visitor",
            "purpose": "Delivery", "noOfPeople": 1, "gatekeeperId": 2 }
}
```

The schemas live in [`src/main/resources/schemas`](src/main/resources/schemas): `envelope.schema.json` and one `<type>.v1.json` for each of the 7 event types. Producers copy them into their test resources and fail their build if an event they write doesn't match. A new incompatible version would be a new file (`.v2.json`) handled alongside the old one.

## Design decisions

Longer write-ups are in [`docs/adr`](docs/adr).

- **[CDC outbox](docs/adr/0001-cdc-outbox.md).** Producers never call Kafka, so a booking can't commit without its event or emit an event that rolled back. flighbooker had a polling outbox with its own mail worker before; that logic now lives here once, for every producer.
- **[Kafka with retry topics](docs/adr/0002-kafka.md).** A failed event moves to a retry topic instead of blocking its partition. Contract violations and permanent errors (such as a reservation the PDF endpoint doesn't know) go straight to the dead-letter topic, because retrying can't fix them.
- **[Push fan-out through Kafka](docs/adr/0003-push-fanout.md).** No sticky sessions or shared session store. Each instance reads every push in its own consumer group and delivers the ones for its own connections.
- **[Tokens, not shared sessions](docs/adr/0004-websocket-tokens.md).** visitormanagement signs a 5-minute token; the hub only holds its public key. The token goes in the STOMP `CONNECT` frame, not the URL, so it stays out of access logs. After connecting, a client may subscribe only to its own queue and may not send.
- **Idempotency at two levels.** `processed_event` makes a redelivered event a no-op. The `delivery` table's unique (event, channel, recipient) key means that when one recipient's email failed and the event is retried, recipients already sent to are skipped.
- **Untrusted input stays bounded.** Event types come from producers, so metrics tag dead letters by topic, not by whatever type a broken message claims, to keep label cardinality fixed.
- **Admin is opt-in.** `/admin/**` uses HTTP Basic and exists only when `HUB_ADMIN_PASSWORD` is set. Prometheus metrics are served only on the management port (9091), which Compose doesn't publish.

## Tests

```bash
./mvnw verify
```

23 tests. The integration tests start real Kafka (`apache/kafka:3.8.0`) and Postgres 16 with Testcontainers, plus a GreenMail SMTP server, so Docker is needed:

- a visit event pushes to the right flat's WebSocket and no other
- a resident's decision pushes to the gatekeeper
- connections with no token, a wrong signature, the wrong audience or an expired token are refused
- a client can't subscribe to another user's queue
- a booking event sends one email with the PDF attached, and the same event delivered twice sends it once
- a mail server that fails twice is retried, and the email goes out on the third attempt
- an event that fails every attempt reaches the dead-letter table after 4 attempts
- an event that breaks the contract goes to the dead-letter table at once, with the reason
- replaying a dead letter needs the admin password, returns 202, and a second replay of the same one returns 409
- the admin API needs credentials, and `/livez` and `/readyz` are public
- unit tests for the schema checks, the routing rules and the retry-topic naming

The two producers have their own contract tests (21 tests in visitormanagement, 24 in flighbooker, all passing on 2026-12-04).

### End-to-end run

On 2026-12-04 the full Compose stack (11 containers) was started on one Windows 11 laptop with Docker 27.3, and two real flows were driven through the producers' own APIs:

- A gatekeeper created a visit with visitormanagement's REST API. The resident's browser, connected to the demo page with a token from `/resident/notifications/token`, showed the alert (screenshot above).
- A traveller booked a flight through flighbooker's web pages. Mailpit received "Your itinerary for flight NH1" with `itinerary.pdf` attached, a real PDF (1,265 bytes) that the hub fetched from flighbooker's internal endpoint.

Afterwards the hub's database held 2 processed events and 2 deliveries, both `SENT` on the first attempt, and the dead-letter list was empty. No load test has been run against the hub yet, so there are no throughput or latency figures here.

## Run it

Clone the three repositories side by side (`visitormanagement`, `flighbooker`, `notification-hub`), then:

```bash
cd notification-hub
cp .env.example .env    # fill in every value; they're for local use only
docker compose up -d --build
```

`connect-init` registers both Debezium connectors once the producers are healthy (it logs `registered ...-outbox`). Then:

| What | Where |
| --- | --- |
| Live alerts demo page | http://localhost:8090/demo.html |
| Mailpit inbox | http://localhost:8025 |
| visitormanagement API | http://localhost:8080 (Swagger UI at `/swagger-ui.html`) |
| flighbooker | http://localhost:8081/flightreservation/ |
| Kafka Connect REST | http://localhost:8083/connectors |
| Hub admin API | http://localhost:8090/admin/dead-letters (user `admin`, `HUB_ADMIN_PASSWORD`) |

To see an alert: create a flat (`insert into flat (number) values ('A-101')` in visitormanagement's MySQL), create a gatekeeper and a resident with the bootstrap admin, fetch a token as the resident, paste it into the demo page, then create a visit as the gatekeeper. To see an email: add a flight to flighbooker's `flight` table, register, book it and open Mailpit.

For development, `docker compose up -d kafka postgres mailpit` starts only what the hub needs, and `./mvnw spring-boot:run` runs the hub against them (set `DB_PASSWORD` to the `HUB_DB_PASSWORD` value).

## Tech stack

Java 17, Spring Boot 3.3, Spring Kafka, Spring WebSocket (STOMP), Spring Security with Nimbus JOSE (RS256 JWT), Spring Data JPA, PostgreSQL, Flyway, JavaMail, networknt json-schema-validator, Micrometer and Prometheus. Infrastructure: Apache Kafka 3.8 (KRaft), Debezium 2.7 MySQL connector with the Outbox Event Router, Mailpit, Docker Compose. Tests: JUnit 5, Testcontainers, GreenMail, Awaitility.

## Limitations

- One Kafka broker and one Connect worker locally: no replication, so this shows the design, not production durability
- Alerts are live only; a user who is offline when a push is sent doesn't get it later
- No user preferences, quiet hours or unsubscribe: every routed notification is sent
- Email and WebSocket only; no SMS or mobile push
- A WebSocket token is checked when the connection opens, not again while it stays open
- Delivery is at least once end to end. Idempotency covers redelivered events, but a crash after the mail server accepts an email and before the delivery row is marked `SENT` can send it twice
- Without `NOTIFY_TOKEN_PRIVATE_KEY`, visitormanagement generates its signing key at start-up, so tokens break on restart
- Metrics and logs only; no distributed tracing across the producers, Kafka and the hub
- No load test yet

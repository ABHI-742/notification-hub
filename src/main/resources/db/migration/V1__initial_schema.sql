-- Events the hub has finished handling. A redelivered copy of an event (Kafka delivers at least once)
-- finds its id here and is skipped.
create table processed_event (
    event_id uuid primary key,
    event_type varchar(64) not null,
    topic varchar(128) not null,
    processed_at timestamptz not null
);

-- One row per message per recipient per channel. A SENT row is never sent again, so when an event is
-- retried after a partial failure only the deliveries that failed are repeated.
create table delivery (
    id bigserial primary key,
    event_id uuid not null,
    event_type varchar(64) not null,
    channel varchar(16) not null,
    recipient varchar(320) not null,
    status varchar(16) not null,
    attempts integer not null,
    last_error varchar(500),
    created_at timestamptz not null,
    sent_at timestamptz,
    constraint uk_delivery unique (event_id, channel, recipient)
);

-- Messages that failed every retry, or could never succeed (invalid contract). An admin can replay them
-- onto their original topic once the cause is fixed.
create table dead_letter (
    id bigserial primary key,
    topic varchar(128) not null,
    message_key varchar(255),
    payload text not null,
    error varchar(1000),
    created_at timestamptz not null,
    replayed_at timestamptz
);
create index idx_dead_letter_pending on dead_letter (replayed_at, id);

#!/bin/sh
# Registers (or updates) both Debezium connectors once Kafka Connect answers. PUT .../config is
# idempotent, so running this again is safe. The password is filled in here so it is not committed.
set -eu
CONNECT=http://connect:8083

until curl -fsS "$CONNECT/connectors" > /dev/null; do
  echo "waiting for Kafka Connect..."
  sleep 3
done

for name in visitormanagement flighbooker; do
  sed "s/__DEBEZIUM_DB_PASSWORD__/${DEBEZIUM_DB_PASSWORD}/" "/debezium/connectors/$name.json" > "/tmp/$name.json"
  curl -fsS -X PUT -H "Content-Type: application/json" --data @"/tmp/$name.json" \
    "$CONNECT/connectors/$name-outbox/config" > /dev/null
  echo "registered $name-outbox"
done

sleep 5
for name in visitormanagement flighbooker; do
  echo "$name-outbox: $(curl -fsS "$CONNECT/connectors/$name-outbox/status")"
done

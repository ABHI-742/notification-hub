package com.abhi.notificationhub.event;

import java.time.Instant;
import java.util.UUID;

import com.fasterxml.jackson.databind.JsonNode;

/**
 * One event as the producers write it to their outbox table (see {@code schemas/envelope.schema.json}).
 *
 * @param eventId unique per event; the hub uses it to ignore redelivered copies
 * @param type for example {@code visit.created}
 * @param version version of the {@code data} schema for this type
 * @param occurredAt when the business change committed
 * @param source the service that wrote the event
 * @param aggregateId the visit or reservation the event is about
 * @param requestId the HTTP request that caused it, for following one action through the logs
 * @param data type-specific fields, checked against {@code schemas/<type>.v<version>.json}
 */
public record EventEnvelope(UUID eventId, String type, int version, Instant occurredAt, String source,
		String aggregateId, String requestId, JsonNode data) {

	public String text(String field) {
		JsonNode node = data.get(field);
		return node == null || node.isNull() ? null : node.asText();
	}

	public Long number(String field) {
		JsonNode node = data.get(field);
		return node == null || node.isNull() ? null : node.asLong();
	}
}

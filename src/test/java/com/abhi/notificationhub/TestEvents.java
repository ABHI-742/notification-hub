package com.abhi.notificationhub;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

/** Builds event JSON the way the producers' outbox writers do. */
public final class TestEvents {

	private static final ObjectMapper MAPPER = new ObjectMapper();

	private TestEvents() {
	}

	public static String event(UUID eventId, String type, String source, String aggregateId, Map<String, Object> data) {
		ObjectNode node = MAPPER.createObjectNode();
		node.put("eventId", eventId.toString());
		node.put("type", type);
		node.put("version", 1);
		node.put("occurredAt", Instant.now().toString());
		node.put("source", source);
		node.put("aggregateId", aggregateId);
		node.put("requestId", "req-" + eventId.toString().substring(0, 8));
		node.set("data", MAPPER.valueToTree(data));
		return node.toString();
	}

	public static String visitCreated(UUID eventId, long visitId, long flatId) {
		return event(eventId, "visit.created", "visitormanagement", String.valueOf(visitId),
				Map.of("visitId", visitId, "flatId", flatId, "flatNumber", "A-" + flatId, "visitorName", "Grace Hopper",
						"purpose", "Delivery", "noOfPeople", 1, "gatekeeperId", 5));
	}

	public static String visitApproved(UUID eventId, long visitId, long flatId, long gatekeeperId) {
		return event(eventId, "visit.approved", "visitormanagement", String.valueOf(visitId),
				Map.of("visitId", visitId, "flatId", flatId, "flatNumber", "A-" + flatId, "visitorName", "Grace Hopper",
						"gatekeeperId", gatekeeperId, "decidedBy", 9));
	}

	public static String reservationConfirmed(UUID eventId, long reservationId, String email) {
		return event(eventId, "reservation.confirmed", "flighbooker", String.valueOf(reservationId),
				Map.of("reservationId", reservationId, "bookingReference", "ref-" + reservationId, "passengerEmail", email,
						"passengerFirstName", "Ada", "flightNumber", "AA1", "airline", "American Airlines",
						"departureCity", "AUS", "arrivalCity", "NYC", "departureDate", "2026-02-05"));
	}
}

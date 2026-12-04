package com.abhi.notificationhub.event;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

import org.junit.jupiter.api.Test;

import com.abhi.notificationhub.TestEvents;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;

class EventParserTest {

	private final EventParser parser = new EventParser(new ObjectMapper().registerModule(new JavaTimeModule()));

	@Test
	void readsAValidEvent() {
		UUID id = UUID.randomUUID();
		EventEnvelope event = parser.parse(TestEvents.visitCreated(id, 100, 1));
		assertThat(event.eventId()).isEqualTo(id);
		assertThat(event.type()).isEqualTo("visit.created");
		assertThat(event.number("flatId")).isEqualTo(1L);
		assertThat(event.text("visitorName")).isEqualTo("Grace Hopper");
		assertThat(event.requestId()).startsWith("req-");
	}

	@Test
	void rejectsMessagesThatAreNotJson() {
		assertThatThrownBy(() -> parser.parse("{nope")).isInstanceOf(InvalidEventException.class)
			.hasMessageContaining("Not valid JSON");
		assertThatThrownBy(() -> parser.parse("")).isInstanceOf(InvalidEventException.class);
	}

	@Test
	void rejectsUnknownTypesAndVersions() {
		String unknownType = TestEvents.visitCreated(UUID.randomUUID(), 1, 1).replace("visit.created", "visit.teleported");
		assertThatThrownBy(() -> parser.parse(unknownType)).isInstanceOf(InvalidEventException.class)
			.hasMessageContaining("envelope");
		String futureVersion = TestEvents.visitCreated(UUID.randomUUID(), 1, 1).replace("\"version\":1", "\"version\":2");
		assertThatThrownBy(() -> parser.parse(futureVersion)).isInstanceOf(InvalidEventException.class)
			.hasMessageContaining("No contract for visit.created.v2");
	}

	@Test
	void rejectsDataThatBreaksTheTypesContract() {
		Map<String, Object> data = new HashMap<>(Map.of("reservationId", 1, "bookingReference", "r", "passengerEmail",
				"not-an-email", "passengerFirstName", "Ada", "flightNumber", "AA1", "airline", "AA", "departureCity", "AUS",
				"arrivalCity", "NYC", "departureDate", "2026-02-05"));
		String badEmail = TestEvents.event(UUID.randomUUID(), "reservation.confirmed", "flighbooker", "1", data);
		assertThatThrownBy(() -> parser.parse(badEmail)).isInstanceOf(InvalidEventException.class)
			.hasMessageContaining("reservation.confirmed.v1");

		data.put("passengerEmail", "ada@example.com");
		data.put("seat", "12A");
		String extraField = TestEvents.event(UUID.randomUUID(), "reservation.confirmed", "flighbooker", "1", data);
		assertThatThrownBy(() -> parser.parse(extraField)).isInstanceOf(InvalidEventException.class)
			.hasMessageContaining("seat");
	}

	@Test
	void rejectsAnEnvelopeWithoutAnEventId() {
		String noId = TestEvents.visitCreated(UUID.randomUUID(), 1, 1).replaceFirst("\"eventId\":\"[^\"]+\",", "");
		assertThatThrownBy(() -> parser.parse(noId)).isInstanceOf(InvalidEventException.class)
			.hasMessageContaining("eventId");
	}
}

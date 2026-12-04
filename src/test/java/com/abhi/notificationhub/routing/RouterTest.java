package com.abhi.notificationhub.routing;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.Map;
import java.util.UUID;

import org.junit.jupiter.api.Test;

import com.abhi.notificationhub.TestEvents;
import com.abhi.notificationhub.event.EventParser;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;

class RouterTest {

	private final EventParser parser = new EventParser(new ObjectMapper().registerModule(new JavaTimeModule()));
	private final Router router = new Router();

	private List<Notification> route(String json) {
		return router.route(parser.parse(json));
	}

	@Test
	void aNewVisitGoesToEveryResidentOfTheFlat() {
		assertThat(route(TestEvents.visitCreated(UUID.randomUUID(), 100, 12))).singleElement().satisfies(n -> {
			assertThat(n.channel()).isEqualTo(Channel.PUSH);
			assertThat(n.recipient()).isEqualTo("flat:12");
			assertThat(n.body()).isEqualTo("Grace Hopper is at the gate for flat A-12 (Delivery) (visit 100).");
		});
	}

	@Test
	void aDecisionGoesToTheGatekeeperWhoRegisteredTheVisit() {
		assertThat(route(TestEvents.visitApproved(UUID.randomUUID(), 100, 12, 5))).singleElement().satisfies(n -> {
			assertThat(n.recipient()).isEqualTo("gatekeeper:5");
			assertThat(n.title()).isEqualTo("Visit approved");
		});
	}

	@Test
	void anExpiredVisitGoesToTheFlatAndTheGatekeeper() {
		String expired = TestEvents.event(UUID.randomUUID(), "visit.expired", "visitormanagement", "100",
				Map.of("visitId", 100, "flatId", 12, "flatNumber", "A-12", "gatekeeperId", 5));
		assertThat(route(expired)).extracting(Notification::recipient).containsExactly("flat:12", "gatekeeper:5");
	}

	@Test
	void aCompletedVisitNotifiesNobody() {
		String completed = TestEvents.event(UUID.randomUUID(), "visit.completed", "visitormanagement", "100",
				Map.of("visitId", 100, "flatId", 12, "flatNumber", "A-12", "gatekeeperId", 5));
		assertThat(route(completed)).isEmpty();
	}

	@Test
	void aBookingEmailsThePassengerTheItinerary() {
		assertThat(route(TestEvents.reservationConfirmed(UUID.randomUUID(), 7, "ada@example.com"))).singleElement()
			.satisfies(n -> {
				assertThat(n.channel()).isEqualTo(Channel.EMAIL);
				assertThat(n.recipient()).isEqualTo("ada@example.com");
				assertThat(n.itineraryReservationId()).isEqualTo(7L);
				assertThat(n.body()).contains("ref-7").contains("AUS to NYC on 2026-02-05");
			});
	}

	@Test
	void checkInEmailsThePassengerWithoutAnAttachment() {
		String checkedIn = TestEvents.event(UUID.randomUUID(), "reservation.checked_in", "flighbooker", "7",
				Map.of("reservationId", 7, "passengerEmail", "ada@example.com", "passengerFirstName", "Ada",
						"flightNumber", "AA1", "numberOfBags", 1));
		assertThat(route(checkedIn)).singleElement().satisfies(n -> {
			assertThat(n.itineraryReservationId()).isNull();
			assertThat(n.body()).contains("with 1 bag.");
		});
	}
}

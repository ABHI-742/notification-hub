package com.abhi.notificationhub.routing;

import java.util.ArrayList;
import java.util.List;

import org.springframework.stereotype.Component;

import com.abhi.notificationhub.event.EventEnvelope;
import com.abhi.notificationhub.event.InvalidEventException;

/**
 * Decides who hears about an event, on which channel, and with what text. Pure logic, no I/O.
 *
 * <ul>
 * <li>{@code visit.created}: every resident of the flat, live.</li>
 * <li>{@code visit.approved} / {@code visit.rejected}: the gatekeeper who registered the visit, live.</li>
 * <li>{@code visit.expired}: the flat and the gatekeeper, live.</li>
 * <li>{@code visit.completed}: nobody (kept for audit).</li>
 * <li>{@code reservation.confirmed}: the passenger, by email with the itinerary PDF.</li>
 * <li>{@code reservation.checked_in}: the passenger, by email.</li>
 * </ul>
 */
@Component
public class Router {

	public static String flat(long flatId) {
		return "flat:" + flatId;
	}

	public static String gatekeeper(long userId) {
		return "gatekeeper:" + userId;
	}

	public List<Notification> route(EventEnvelope event) {
		return switch (event.type()) {
			case "visit.created" -> List.of(Notification.push(flat(event.number("flatId")), "Visitor at the gate",
					"%s is at the gate for flat %s%s (visit %d).".formatted(visitor(event), event.text("flatNumber"),
							purpose(event), event.number("visitId"))));
			case "visit.approved", "visit.rejected" -> {
				String decision = event.type().equals("visit.approved") ? "approved" : "rejected";
				if (event.number("gatekeeperId") == null) {
					yield List.of();
				}
				yield List.of(Notification.push(gatekeeper(event.number("gatekeeperId")), "Visit " + decision,
						"Flat %s %s visit %d%s.".formatted(event.text("flatNumber"), decision, event.number("visitId"),
								forVisitor(event))));
			}
			case "visit.expired" -> {
				String body = "Visit %d to flat %s%s expired without a decision.".formatted(event.number("visitId"),
						event.text("flatNumber"), forVisitor(event));
				List<Notification> notifications = new ArrayList<>();
				notifications.add(Notification.push(flat(event.number("flatId")), "Visit expired", body));
				if (event.number("gatekeeperId") != null) {
					notifications.add(Notification.push(gatekeeper(event.number("gatekeeperId")), "Visit expired", body));
				}
				yield notifications;
			}
			case "visit.completed" -> List.of();
			case "reservation.confirmed" -> List.of(Notification.emailWithItinerary(event.text("passengerEmail"),
					"Your itinerary for flight " + event.text("flightNumber"),
					"""
					Hello %s,

					Your booking %s is confirmed: %s flight %s from %s to %s%s.
					Your itinerary is attached.
					""".formatted(event.text("passengerFirstName"), event.text("bookingReference"), event.text("airline"),
							event.text("flightNumber"), event.text("departureCity"), event.text("arrivalCity"),
							event.text("departureDate") == null ? "" : " on " + event.text("departureDate")),
					event.number("reservationId")));
			case "reservation.checked_in" -> {
				Long bags = event.number("numberOfBags");
				yield List.of(Notification.email(event.text("passengerEmail"),
						"You are checked in for flight " + event.text("flightNumber"),
						"""
						Hello %s,

						You are checked in for flight %s%s. Have a good trip.
						""".formatted(event.text("passengerFirstName"), event.text("flightNumber"),
								bags == null ? "" : " with " + bags + (bags == 1 ? " bag" : " bags"))));
			}
			default -> throw new InvalidEventException("No route for " + event.type());
		};
	}

	private static String visitor(EventEnvelope event) {
		String name = event.text("visitorName");
		return name == null || name.isBlank() ? "A visitor" : name;
	}

	private static String forVisitor(EventEnvelope event) {
		String name = event.text("visitorName");
		return name == null || name.isBlank() ? "" : " (" + name + ")";
	}

	private static String purpose(EventEnvelope event) {
		String purpose = event.text("purpose");
		return purpose == null || purpose.isBlank() ? "" : " (" + purpose + ")";
	}
}

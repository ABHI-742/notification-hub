package com.abhi.notificationhub.routing;

/**
 * One message to one recipient on one channel.
 *
 * @param recipient an email address for {@link Channel#EMAIL}; for {@link Channel#PUSH}, a WebSocket
 *        user such as {@code flat:12} (every resident of flat 12) or {@code gatekeeper:5}
 * @param itineraryReservationId when set, the flighbooker itinerary PDF for this reservation is attached
 */
public record Notification(Channel channel, String recipient, String title, String body,
		Long itineraryReservationId) {

	public static Notification push(String recipient, String title, String body) {
		return new Notification(Channel.PUSH, recipient, title, body, null);
	}

	public static Notification email(String to, String subject, String body) {
		return new Notification(Channel.EMAIL, to, subject, body, null);
	}

	public static Notification emailWithItinerary(String to, String subject, String body, long reservationId) {
		return new Notification(Channel.EMAIL, to, subject, body, reservationId);
	}
}

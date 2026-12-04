package com.abhi.notificationhub.channel;

import org.springframework.core.io.ByteArrayResource;
import org.springframework.mail.javamail.JavaMailSender;
import org.springframework.mail.javamail.MimeMessageHelper;
import org.springframework.stereotype.Component;

import com.abhi.notificationhub.config.HubProperties;
import com.abhi.notificationhub.event.PermanentFailureException;
import com.abhi.notificationhub.routing.Notification;

import jakarta.mail.MessagingException;
import jakarta.mail.internet.MimeMessage;

/**
 * Sends one email, attaching the itinerary PDF when the notification asks for it. A message that
 * cannot even be built (a malformed address) is permanent; an SMTP failure is thrown and retried.
 */
@Component
public class EmailSender {

	private final JavaMailSender mail;
	private final ItineraryClient itineraries;
	private final String from;

	public EmailSender(JavaMailSender mail, ItineraryClient itineraries, HubProperties properties) {
		this.mail = mail;
		this.itineraries = itineraries;
		this.from = properties.mail().from();
	}

	public void send(Notification notification) {
		byte[] itinerary = notification.itineraryReservationId() == null ? null
				: itineraries.fetchItinerary(notification.itineraryReservationId());
		MimeMessage message = mail.createMimeMessage();
		try {
			MimeMessageHelper helper = new MimeMessageHelper(message, itinerary != null, "UTF-8");
			helper.setFrom(from);
			helper.setTo(notification.recipient());
			helper.setSubject(notification.title());
			helper.setText(notification.body());
			if (itinerary != null) {
				helper.addAttachment("itinerary.pdf", new ByteArrayResource(itinerary), "application/pdf");
			}
		}
		catch (MessagingException e) {
			throw new PermanentFailureException("Could not build the email: " + e.getMessage(), e);
		}
		mail.send(message);
	}
}

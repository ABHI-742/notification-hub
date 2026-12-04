package com.abhi.notificationhub.service;

import java.time.Instant;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.stereotype.Service;

import com.abhi.notificationhub.channel.EmailSender;
import com.abhi.notificationhub.channel.PushSender;
import com.abhi.notificationhub.event.EventEnvelope;
import com.abhi.notificationhub.routing.Notification;
import com.abhi.notificationhub.routing.Router;
import com.abhi.notificationhub.store.Delivery;
import com.abhi.notificationhub.store.DeliveryRepository;
import com.abhi.notificationhub.store.ProcessedEvent;
import com.abhi.notificationhub.store.ProcessedEventRepository;

/**
 * Handles one event at most once from the recipient's point of view, given that Kafka delivers it at
 * least once:
 * <ol>
 * <li>An event already in {@code processed_event} is a redelivered copy and is skipped.</li>
 * <li>Each notification has its own {@code delivery} row. One already SENT is not sent again, so when
 * an event is retried after a partial failure only the failed deliveries are repeated.</li>
 * <li>When every delivery has gone out, the event is recorded in {@code processed_event}.</li>
 * </ol>
 * A failure is recorded on its delivery row and rethrown, which sends the event to the next retry topic.
 *
 * <p>What is not covered: if the process dies after the SMTP server accepted an email but before its
 * row is saved, the email is sent again on redelivery. Making SMTP itself idempotent is not possible.
 */
@Service
public class NotificationService {

	private static final Logger LOGGER = LoggerFactory.getLogger(NotificationService.class);

	private final Router router;
	private final EmailSender email;
	private final PushSender push;
	private final ProcessedEventRepository processed;
	private final DeliveryRepository deliveries;
	private final HubMetrics metrics;

	public NotificationService(Router router, EmailSender email, PushSender push, ProcessedEventRepository processed,
			DeliveryRepository deliveries, HubMetrics metrics) {
		this.router = router;
		this.email = email;
		this.push = push;
		this.processed = processed;
		this.deliveries = deliveries;
		this.metrics = metrics;
	}

	public void handle(EventEnvelope event, String topic) {
		if (processed.existsById(event.eventId())) {
			LOGGER.info("Skipping {} {}: already handled", event.type(), event.eventId());
			metrics.event(event.type(), "duplicate");
			return;
		}
		for (Notification notification : router.route(event)) {
			deliver(event, notification);
		}
		try {
			processed.saveAndFlush(new ProcessedEvent(event.eventId(), event.type(), topic, Instant.now()));
		}
		catch (DataIntegrityViolationException e) {
			// Another consumer finished the same event first (possible during a rebalance). Its deliveries
			// and ours share the same rows, so nothing was sent twice.
			LOGGER.info("{} {} was recorded by another consumer", event.type(), event.eventId());
		}
		metrics.event(event.type(), "processed");
		metrics.lag(event.occurredAt());
		LOGGER.info("Handled {} {}", event.type(), event.eventId());
	}

	private void deliver(EventEnvelope event, Notification notification) {
		Delivery delivery = deliveries
			.findByEventIdAndChannelAndRecipient(event.eventId(), notification.channel(), notification.recipient())
			.orElseGet(() -> new Delivery(event.eventId(), event.type(), notification.channel(),
					notification.recipient(), Instant.now()));
		if (delivery.getId() != null && delivery.getStatus() == Delivery.Status.SENT) {
			return;
		}
		try {
			switch (notification.channel()) {
				case EMAIL -> email.send(notification);
				case PUSH -> push.send(event, notification);
			}
		}
		catch (RuntimeException e) {
			delivery.markFailed(e.getClass().getSimpleName() + ": " + e.getMessage());
			deliveries.save(delivery);
			metrics.send(notification.channel(), "failed");
			throw e;
		}
		delivery.markSent(Instant.now());
		deliveries.save(delivery);
		metrics.send(notification.channel(), "sent");
	}
}

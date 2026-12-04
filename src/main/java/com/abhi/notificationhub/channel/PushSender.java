package com.abhi.notificationhub.channel;

import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import com.abhi.notificationhub.config.HubProperties;
import com.abhi.notificationhub.event.EventEnvelope;
import com.abhi.notificationhub.routing.Notification;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;

/**
 * Hands a live message to every hub instance through the push topic (see {@link PushFanout}).
 *
 * <p>A browser's WebSocket is connected to one instance, but the event may be consumed by another, so
 * the consuming instance cannot deliver it directly. Every instance reads the push topic and forwards
 * the message to the sessions it holds. The send waits for Kafka's acknowledgement, so a delivery is
 * recorded as sent only once every instance can see it.
 */
@Component
public class PushSender {

	private final KafkaTemplate<String, String> kafka;
	private final ObjectMapper mapper;
	private final String topic;

	public PushSender(KafkaTemplate<String, String> kafka, ObjectMapper mapper, HubProperties properties) {
		this.kafka = kafka;
		this.mapper = mapper;
		this.topic = properties.topics().push();
	}

	public void send(EventEnvelope event, Notification notification) {
		PushMessage message = new PushMessage(event.eventId(), event.type(), notification.title(), notification.body(),
				event.occurredAt());
		try {
			kafka.send(topic, notification.recipient(), mapper.writeValueAsString(message)).get(10, TimeUnit.SECONDS);
		}
		catch (InterruptedException e) {
			Thread.currentThread().interrupt();
			throw new IllegalStateException("Interrupted while publishing a push message", e);
		}
		catch (ExecutionException | TimeoutException e) {
			throw new IllegalStateException("Could not publish a push message", e);
		}
		catch (JsonProcessingException e) {
			throw new IllegalStateException(e);
		}
	}
}

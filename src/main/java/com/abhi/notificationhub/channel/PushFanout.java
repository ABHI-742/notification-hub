package com.abhi.notificationhub.channel;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.simp.SimpMessagingTemplate;
import org.springframework.stereotype.Component;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;

/**
 * Every hub instance reads the push topic in its own consumer group (so each one sees every message)
 * from the newest offset, and forwards each message to the recipient's WebSocket sessions on this
 * instance. Instances with no session for the recipient drop it.
 *
 * <p>Pushes are live-only: a browser that is not connected when the message passes misses it, and the
 * resident's visit list in visitormanagement remains the source of truth.
 */
@Component
public class PushFanout {

	public static final String LISTENER_ID = "push-fanout";
	public static final String DESTINATION = "/queue/notifications";

	private static final Logger LOGGER = LoggerFactory.getLogger(PushFanout.class);

	private final SimpMessagingTemplate messaging;
	private final ObjectMapper mapper;

	public PushFanout(SimpMessagingTemplate messaging, ObjectMapper mapper) {
		this.messaging = messaging;
		this.mapper = mapper;
	}

	@KafkaListener(id = LISTENER_ID, topics = "${hub.topics.push}",
			groupId = "notification-hub-push-${hub.instance-id:${random.uuid}}", concurrency = "1",
			properties = { "auto.offset.reset=latest" })
	public void forward(ConsumerRecord<String, String> record) {
		try {
			PushMessage message = mapper.readValue(record.value(), PushMessage.class);
			messaging.convertAndSendToUser(record.key(), DESTINATION, message);
		}
		catch (JsonProcessingException e) {
			LOGGER.warn("Dropping an unreadable push message at offset {}", record.offset());
		}
	}
}

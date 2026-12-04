package com.abhi.notificationhub.service;

import java.nio.charset.StandardCharsets;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.kafka.annotation.DltHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.kafka.retrytopic.TopicSuffixingStrategy;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.retry.annotation.Backoff;
import org.springframework.stereotype.Component;

import com.abhi.notificationhub.event.EventEnvelope;
import com.abhi.notificationhub.event.EventParser;
import com.abhi.notificationhub.event.PermanentFailureException;

/**
 * Consumes {@code visit.events} and {@code flight.events}.
 *
 * <p>A failed event is not retried in place, which would block every later event on its partition.
 * It is republished to a retry topic and consumed again after 10 s, then 1 min, then 5 min (each its
 * own topic), and after the last attempt lands on the dead-letter topic. A {@link PermanentFailureException}
 * (bad contract, unknown reservation) skips the retries. Dead letters are stored in Postgres, where an
 * admin can list and replay them.
 */
@Component
public class EventConsumer {

	private static final Logger LOGGER = LoggerFactory.getLogger(EventConsumer.class);

	private final EventParser parser;
	private final NotificationService notifications;
	private final DeadLetterService deadLetters;
	private final HubMetrics metrics;

	public EventConsumer(EventParser parser, NotificationService notifications, DeadLetterService deadLetters,
			HubMetrics metrics) {
		this.parser = parser;
		this.notifications = notifications;
		this.deadLetters = deadLetters;
		this.metrics = metrics;
	}

	@RetryableTopic(attempts = "${hub.retry.attempts}",
			backoff = @Backoff(delayExpression = "${hub.retry.initial-delay-ms}",
					multiplierExpression = "${hub.retry.multiplier}", maxDelayExpression = "${hub.retry.max-delay-ms}"),
			exclude = PermanentFailureException.class, traversingCauses = "true",
			topicSuffixingStrategy = TopicSuffixingStrategy.SUFFIX_WITH_INDEX_VALUE,
			numPartitions = "${hub.topics.partitions}", replicationFactor = "-1")
	@KafkaListener(id = "events", groupId = "${spring.kafka.consumer.group-id}",
			topics = { "${hub.topics.visits}", "${hub.topics.flights}" })
	public void onEvent(ConsumerRecord<String, String> record) {
		EventEnvelope event = parser.parse(record.value());
		MDC.put("requestId", event.requestId() == null ? "" : event.requestId());
		MDC.put("eventId", event.eventId().toString());
		try {
			notifications.handle(event, TopicNames.original(record.topic()));
		}
		finally {
			MDC.remove("requestId");
			MDC.remove("eventId");
		}
	}

	@DltHandler
	public void onDeadLetter(ConsumerRecord<String, String> record) {
		String reason = reason(record);
		String topic = TopicNames.original(record.topic());
		deadLetters.store(topic, record.key(), record.value(), reason);
		metrics.deadLetter(topic);
		LOGGER.error("Dead letter from {} (key {}): {}", topic, record.key(), reason);
	}

	/**
	 * The listener's exception is wrapped by Spring, so the useful reason is the innermost
	 * "Caused by" line of the stack trace header; the exception message header is the fallback.
	 */
	static String reason(ConsumerRecord<String, String> record) {
		String trace = header(record, KafkaHeaders.EXCEPTION_STACKTRACE);
		if (trace != null) {
			String cause = null;
			for (String line : trace.split("\\R")) {
				if (line.startsWith("Caused by: ")) {
					cause = line.substring("Caused by: ".length());
				}
			}
			if (cause != null) {
				return cause;
			}
		}
		String message = header(record, KafkaHeaders.EXCEPTION_MESSAGE);
		return message == null ? "unknown" : message;
	}

	private static String header(ConsumerRecord<String, String> record, String name) {
		Header header = record.headers().lastHeader(name);
		return header == null || header.value() == null ? null : new String(header.value(), StandardCharsets.UTF_8);
	}

}

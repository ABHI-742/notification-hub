package com.abhi.notificationhub.service;

import java.time.Duration;
import java.time.Instant;

import org.springframework.stereotype.Component;

import com.abhi.notificationhub.routing.Channel;
import com.abhi.notificationhub.store.DeadLetterRepository;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;

/**
 * <ul>
 * <li>{@code notification_events_total{type,outcome}}: outcome is processed or duplicate.</li>
 * <li>{@code notification_dead_letters_total{topic}}: events that ended on the dead-letter topic.</li>
 * <li>{@code notifications_total{channel,outcome}}: each send attempt, sent or failed.</li>
 * <li>{@code notification_event_lag_seconds}: from the business change committing to the hub finishing
 * the event, which includes Debezium, Kafka and every retry.</li>
 * <li>{@code notification_dead_letters_pending}: dead letters nobody has replayed yet.</li>
 * </ul>
 */
@Component
public class HubMetrics {

	private final MeterRegistry registry;
	private final Timer lag;

	public HubMetrics(MeterRegistry registry, DeadLetterRepository deadLetters) {
		this.registry = registry;
		this.lag = Timer.builder("notification.event.lag")
			.description("Time from the business change to the hub finishing the event")
			.register(registry);
		Gauge.builder("notification.dead_letters.pending", deadLetters, DeadLetterRepository::countByReplayedAtIsNull)
			.description("Dead letters not replayed yet")
			.register(registry);
	}

	public void event(String type, String outcome) {
		registry.counter("notification.events", "type", type, "outcome", outcome).increment();
	}

	/** Tagged by topic only: a dead letter may be unreadable, so its type is not trusted as a tag. */
	public void deadLetter(String topic) {
		registry.counter("notification.dead_letters", "topic", topic).increment();
	}

	public void send(Channel channel, String outcome) {
		registry.counter("notifications", "channel", channel.name(), "outcome", outcome).increment();
	}

	public void lag(Instant occurredAt) {
		Duration lagTime = Duration.between(occurredAt, Instant.now());
		if (!lagTime.isNegative()) {
			lag.record(lagTime);
		}
	}
}

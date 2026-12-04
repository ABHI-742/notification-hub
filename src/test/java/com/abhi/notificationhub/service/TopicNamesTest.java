package com.abhi.notificationhub.service;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.support.KafkaHeaders;

class TopicNamesTest {

	@Test
	void retryAndDeadLetterTopicsMapBackToTheOriginal() {
		assertThat(TopicNames.original("visit.events")).isEqualTo("visit.events");
		assertThat(TopicNames.original("visit.events-retry-0")).isEqualTo("visit.events");
		assertThat(TopicNames.original("flight.events-retry-2")).isEqualTo("flight.events");
		assertThat(TopicNames.original("flight.events-dlt")).isEqualTo("flight.events");
	}

	@Test
	void theDeadLetterReasonIsTheInnermostCause() {
		ConsumerRecord<String, String> record = new ConsumerRecord<>("visit.events-dlt", 0, 0, "1", "{}");
		record.headers().add(KafkaHeaders.EXCEPTION_MESSAGE, "Listener method threw exception".getBytes(StandardCharsets.UTF_8));
		record.headers().add(KafkaHeaders.EXCEPTION_STACKTRACE, """
				org.springframework.kafka.listener.ListenerExecutionFailedException: Listener failed
					at ...
				Caused by: java.lang.IllegalStateException: wrapper
					at ...
				Caused by: com.abhi.notificationhub.event.InvalidEventException: Not valid JSON: x
					at ...
				""".getBytes(StandardCharsets.UTF_8));
		assertThat(EventConsumer.reason(record)).isEqualTo("com.abhi.notificationhub.event.InvalidEventException: Not valid JSON: x");

		ConsumerRecord<String, String> noTrace = new ConsumerRecord<>("visit.events-dlt", 0, 0, "1", "{}");
		noTrace.headers().add(KafkaHeaders.EXCEPTION_MESSAGE, "boom".getBytes(StandardCharsets.UTF_8));
		assertThat(EventConsumer.reason(noTrace)).isEqualTo("boom");
	}
}

package com.abhi.notificationhub.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.retrytopic.RetryTopicSchedulerWrapper;
import org.springframework.scheduling.concurrent.ThreadPoolTaskScheduler;

/**
 * Creates the topics with a known partition count (the partition key keeps one flat's or one
 * reservation's events in order), and gives the retry topics their own scheduler for back-off.
 */
@Configuration
public class KafkaConfig {

	@Bean
	NewTopic visitEvents(HubProperties properties) {
		return TopicBuilder.name(properties.topics().visits()).partitions(properties.topics().partitions()).build();
	}

	@Bean
	NewTopic flightEvents(HubProperties properties) {
		return TopicBuilder.name(properties.topics().flights()).partitions(properties.topics().partitions()).build();
	}

	@Bean
	NewTopic pushEvents(HubProperties properties) {
		return TopicBuilder.name(properties.topics().push()).partitions(properties.topics().partitions()).build();
	}

	@Bean
	RetryTopicSchedulerWrapper retryTopicScheduler() {
		ThreadPoolTaskScheduler scheduler = new ThreadPoolTaskScheduler();
		scheduler.setThreadNamePrefix("retry-backoff-");
		scheduler.initialize();
		return new RetryTopicSchedulerWrapper(scheduler);
	}
}

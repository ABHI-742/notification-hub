package com.abhi.notificationhub.service;

import java.time.Instant;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import org.springframework.http.HttpStatus;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.server.ResponseStatusException;

import com.abhi.notificationhub.store.DeadLetter;
import com.abhi.notificationhub.store.DeadLetterRepository;

@Service
public class DeadLetterService {

	private final DeadLetterRepository deadLetters;
	private final KafkaTemplate<String, String> kafka;

	public DeadLetterService(DeadLetterRepository deadLetters, KafkaTemplate<String, String> kafka) {
		this.deadLetters = deadLetters;
		this.kafka = kafka;
	}

	public DeadLetter store(String topic, String key, String payload, String error) {
		return deadLetters.save(new DeadLetter(topic, key, payload == null ? "" : payload, error, Instant.now()));
	}

	public List<DeadLetter> pending() {
		return deadLetters.findTop100ByReplayedAtIsNullOrderByIdAsc();
	}

	/**
	 * Publishes the message again to its original topic, with its original key so it keeps its
	 * partition and ordering. The hub then handles it like any new message: if the event had in fact
	 * been handled, the processed_event check skips it; if it fails again it becomes a new dead letter.
	 */
	@Transactional
	public DeadLetter replay(long id) {
		DeadLetter deadLetter = deadLetters.findById(id)
			.orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "No dead letter " + id));
		if (deadLetter.getReplayedAt() != null) {
			throw new ResponseStatusException(HttpStatus.CONFLICT, "Dead letter " + id + " was already replayed");
		}
		try {
			kafka.send(deadLetter.getTopic(), deadLetter.getMessageKey(), deadLetter.getPayload()).get(10, TimeUnit.SECONDS);
		}
		catch (InterruptedException e) {
			Thread.currentThread().interrupt();
			throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, "Interrupted", e);
		}
		catch (ExecutionException | TimeoutException e) {
			throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, "Kafka did not accept the replay", e);
		}
		deadLetter.markReplayed(Instant.now());
		return deadLetters.save(deadLetter);
	}
}

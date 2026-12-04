package com.abhi.notificationhub.store;

import java.time.Instant;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

@Entity
@Table(name = "dead_letter")
public class DeadLetter {

	@Id
	@GeneratedValue(strategy = GenerationType.IDENTITY)
	private Long id;

	/** The topic the message was first published to, which is where a replay sends it. */
	@Column(nullable = false)
	private String topic;

	@Column(name = "message_key")
	private String messageKey;

	@Column(nullable = false, columnDefinition = "text")
	private String payload;

	private String error;

	@Column(name = "created_at", nullable = false)
	private Instant createdAt;

	@Column(name = "replayed_at")
	private Instant replayedAt;

	protected DeadLetter() {
	}

	public DeadLetter(String topic, String messageKey, String payload, String error, Instant createdAt) {
		this.topic = topic;
		this.messageKey = messageKey;
		this.payload = payload;
		this.error = error == null ? null : error.substring(0, Math.min(error.length(), 1000));
		this.createdAt = createdAt;
	}

	public void markReplayed(Instant at) {
		replayedAt = at;
	}

	public Long getId() {
		return id;
	}

	public String getTopic() {
		return topic;
	}

	public String getMessageKey() {
		return messageKey;
	}

	public String getPayload() {
		return payload;
	}

	public String getError() {
		return error;
	}

	public Instant getCreatedAt() {
		return createdAt;
	}

	public Instant getReplayedAt() {
		return replayedAt;
	}
}

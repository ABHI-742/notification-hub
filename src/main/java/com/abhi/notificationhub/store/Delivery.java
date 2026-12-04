package com.abhi.notificationhub.store;

import java.time.Instant;
import java.util.UUID;

import com.abhi.notificationhub.routing.Channel;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

@Entity
@Table(name = "delivery")
public class Delivery {

	public enum Status {
		SENT, FAILED
	}

	@Id
	@GeneratedValue(strategy = GenerationType.IDENTITY)
	private Long id;

	@Column(name = "event_id", nullable = false)
	private UUID eventId;

	@Column(name = "event_type", nullable = false)
	private String eventType;

	@Enumerated(EnumType.STRING)
	@Column(nullable = false)
	private Channel channel;

	@Column(nullable = false)
	private String recipient;

	@Enumerated(EnumType.STRING)
	@Column(nullable = false)
	private Status status;

	@Column(nullable = false)
	private int attempts;

	@Column(name = "last_error")
	private String lastError;

	@Column(name = "created_at", nullable = false)
	private Instant createdAt;

	@Column(name = "sent_at")
	private Instant sentAt;

	protected Delivery() {
	}

	public Delivery(UUID eventId, String eventType, Channel channel, String recipient, Instant createdAt) {
		this.eventId = eventId;
		this.eventType = eventType;
		this.channel = channel;
		this.recipient = recipient;
		this.createdAt = createdAt;
		this.status = Status.FAILED;
	}

	public void markSent(Instant at) {
		attempts++;
		status = Status.SENT;
		sentAt = at;
		lastError = null;
	}

	public void markFailed(String error) {
		attempts++;
		status = Status.FAILED;
		lastError = error == null ? null : error.substring(0, Math.min(error.length(), 500));
	}

	public Long getId() {
		return id;
	}

	public UUID getEventId() {
		return eventId;
	}

	public String getEventType() {
		return eventType;
	}

	public Channel getChannel() {
		return channel;
	}

	public String getRecipient() {
		return recipient;
	}

	public Status getStatus() {
		return status;
	}

	public int getAttempts() {
		return attempts;
	}

	public String getLastError() {
		return lastError;
	}

	public Instant getCreatedAt() {
		return createdAt;
	}

	public Instant getSentAt() {
		return sentAt;
	}
}

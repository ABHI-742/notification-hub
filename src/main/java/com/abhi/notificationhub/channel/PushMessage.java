package com.abhi.notificationhub.channel;

import java.time.Instant;
import java.util.UUID;

/** What a browser receives on {@code /user/queue/notifications}. */
public record PushMessage(UUID eventId, String type, String title, String body, Instant occurredAt) {
}

package com.abhi.notificationhub.routing;

public enum Channel {
	/** An email through the configured SMTP server (Mailpit locally). */
	EMAIL,
	/** A live message to every browser session of the recipient, over WebSocket (STOMP). */
	PUSH
}

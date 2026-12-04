package com.abhi.notificationhub.event;

/**
 * A failure that retrying cannot fix, such as a malformed event or a reservation the producer says does
 * not exist. These skip the retry topics and go straight to the dead-letter topic.
 */
public class PermanentFailureException extends RuntimeException {

	public PermanentFailureException(String message) {
		super(message);
	}

	public PermanentFailureException(String message, Throwable cause) {
		super(message, cause);
	}
}

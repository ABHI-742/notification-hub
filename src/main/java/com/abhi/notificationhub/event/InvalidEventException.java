package com.abhi.notificationhub.event;

/** The message is not valid JSON, or does not match the contract for its type and version. */
public class InvalidEventException extends PermanentFailureException {

	public InvalidEventException(String message) {
		super(message);
	}

	public InvalidEventException(String message, Throwable cause) {
		super(message, cause);
	}
}

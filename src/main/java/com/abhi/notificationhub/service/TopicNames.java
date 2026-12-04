package com.abhi.notificationhub.service;

/** Maps a retry or dead-letter topic name back to the topic the message was first published to. */
public final class TopicNames {

	private TopicNames() {
	}

	public static String original(String topic) {
		return topic.replaceFirst("-(retry(-\\d+)?|dlt)$", "");
	}
}

package com.abhi.notificationhub.config;

import java.util.List;

import org.springframework.boot.context.properties.ConfigurationProperties;

/** Settings under {@code hub.*} in application.properties. */
@ConfigurationProperties("hub")
public record HubProperties(Topics topics, Mail mail, Tokens tokens, Flighbooker flighbooker, Admin admin,
		Websocket websocket) {

	/** Kafka topics. {@code push} carries live messages to every hub instance (see PushFanout). */
	public record Topics(String visits, String flights, String push, int partitions) {
	}

	public record Mail(String from) {
	}

	/**
	 * How WebSocket tokens from visitormanagement are checked: against its JWK set, or against a PEM
	 * public key when {@code publicKey} is set (tests, or a deployment without network access to it).
	 */
	public record Tokens(String jwkSetUri, String publicKey, String issuer, String audience) {
	}

	/** Where to fetch itinerary PDFs, and the shared token that flighbooker's internal endpoint expects. */
	public record Flighbooker(String baseUrl, String serviceToken) {
	}

	/** The admin account for /admin/**. With no password, no admin account exists. */
	public record Admin(String username, String password) {
	}

	public record Websocket(List<String> allowedOrigins) {
	}
}

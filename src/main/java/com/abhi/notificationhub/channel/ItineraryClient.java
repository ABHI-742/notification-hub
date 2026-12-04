package com.abhi.notificationhub.channel;

import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.client.HttpClientErrorException;
import org.springframework.web.client.RestClient;

import com.abhi.notificationhub.config.HubProperties;
import com.abhi.notificationhub.event.PermanentFailureException;

/**
 * Fetches a reservation's itinerary PDF from flighbooker, which stays the one owner of itinerary
 * content. A 404 is permanent (the reservation does not exist); anything else, such as flighbooker
 * being down, is thrown as is and retried.
 */
@Component
public class ItineraryClient {

	private final RestClient rest;

	public ItineraryClient(RestClient.Builder builder, HubProperties properties) {
		SimpleClientHttpRequestFactory requestFactory = new SimpleClientHttpRequestFactory();
		requestFactory.setConnectTimeout(3_000);
		requestFactory.setReadTimeout(10_000);
		this.rest = builder.baseUrl(properties.flighbooker().baseUrl())
			.requestFactory(requestFactory)
			.defaultHeader("X-Service-Token", properties.flighbooker().serviceToken())
			.build();
	}

	public byte[] fetchItinerary(long reservationId) {
		try {
			return rest.get()
				.uri("/internal/reservations/{id}/itinerary.pdf", reservationId)
				.accept(MediaType.APPLICATION_PDF)
				.retrieve()
				.body(byte[].class);
		}
		catch (HttpClientErrorException e) {
			if (e.getStatusCode() == HttpStatus.NOT_FOUND) {
				throw new PermanentFailureException("flighbooker has no reservation " + reservationId, e);
			}
			throw e;
		}
	}
}

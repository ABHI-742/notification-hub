package com.abhi.notificationhub.web;

import java.util.List;
import java.util.UUID;

import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

import com.abhi.notificationhub.service.DeadLetterService;
import com.abhi.notificationhub.store.DeadLetter;
import com.abhi.notificationhub.store.Delivery;
import com.abhi.notificationhub.store.DeliveryRepository;

/** Operator endpoints, HTTP Basic with the admin account. */
@RestController
@RequestMapping("/admin")
public class AdminController {

	private final DeliveryRepository deliveries;
	private final DeadLetterService deadLetters;

	public AdminController(DeliveryRepository deliveries, DeadLetterService deadLetters) {
		this.deliveries = deliveries;
		this.deadLetters = deadLetters;
	}

	/** Deliveries for one event, or the latest 100. */
	@GetMapping("/deliveries")
	public List<Delivery> deliveries(@RequestParam(required = false) UUID eventId) {
		return eventId == null ? deliveries.findTop100ByOrderByIdDesc() : deliveries.findByEventIdOrderByIdAsc(eventId);
	}

	/** Dead letters not replayed yet, oldest first. */
	@GetMapping("/dead-letters")
	public List<DeadLetter> deadLetters() {
		return deadLetters.pending();
	}

	@PostMapping("/dead-letters/{id}/replay")
	@ResponseStatus(HttpStatus.ACCEPTED)
	public DeadLetter replay(@PathVariable long id) {
		return deadLetters.replay(id);
	}
}

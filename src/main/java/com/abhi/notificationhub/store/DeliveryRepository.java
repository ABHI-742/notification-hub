package com.abhi.notificationhub.store;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

import org.springframework.data.jpa.repository.JpaRepository;

import com.abhi.notificationhub.routing.Channel;

public interface DeliveryRepository extends JpaRepository<Delivery, Long> {

	Optional<Delivery> findByEventIdAndChannelAndRecipient(UUID eventId, Channel channel, String recipient);

	List<Delivery> findByEventIdOrderByIdAsc(UUID eventId);

	List<Delivery> findTop100ByOrderByIdDesc();
}

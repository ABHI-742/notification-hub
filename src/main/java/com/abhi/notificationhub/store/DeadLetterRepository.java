package com.abhi.notificationhub.store;

import java.util.List;

import org.springframework.data.jpa.repository.JpaRepository;

public interface DeadLetterRepository extends JpaRepository<DeadLetter, Long> {

	List<DeadLetter> findTop100ByReplayedAtIsNullOrderByIdAsc();

	long countByReplayedAtIsNull();
}

package com.abhi.notificationhub;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.lang.reflect.Type;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.interfaces.RSAPrivateKey;
import java.time.Duration;
import java.time.Instant;
import java.util.Base64;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.utils.ContainerTestUtils;
import org.springframework.messaging.converter.MappingJackson2MessageConverter;
import org.springframework.messaging.simp.stomp.StompFrameHandler;
import org.springframework.messaging.simp.stomp.StompHeaders;
import org.springframework.messaging.simp.stomp.StompSession;
import org.springframework.messaging.simp.stomp.StompSessionHandlerAdapter;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.web.client.ResourceAccessException;
import org.springframework.web.socket.WebSocketHttpHeaders;
import org.springframework.web.socket.client.standard.StandardWebSocketClient;
import org.springframework.web.socket.messaging.WebSocketStompClient;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

import com.abhi.notificationhub.channel.ItineraryClient;
import com.abhi.notificationhub.channel.PushFanout;
import com.abhi.notificationhub.channel.PushMessage;
import com.abhi.notificationhub.event.PermanentFailureException;
import com.abhi.notificationhub.store.DeadLetter;
import com.abhi.notificationhub.store.DeadLetterRepository;
import com.abhi.notificationhub.store.Delivery;
import com.abhi.notificationhub.store.DeliveryRepository;
import com.abhi.notificationhub.store.ProcessedEventRepository;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.icegreen.greenmail.junit5.GreenMailExtension;
import com.icegreen.greenmail.util.GreenMailUtil;
import com.icegreen.greenmail.util.ServerSetupTest;
import com.nimbusds.jose.JWSAlgorithm;
import com.nimbusds.jose.JWSHeader;
import com.nimbusds.jose.crypto.RSASSASigner;
import com.nimbusds.jwt.JWTClaimsSet;
import com.nimbusds.jwt.SignedJWT;

import jakarta.mail.internet.MimeMessage;
import jakarta.mail.internet.MimeMultipart;

/**
 * The whole hub against real Kafka and PostgreSQL (Testcontainers) and an in-process SMTP server.
 * Events are published to the same topics Debezium writes to, in the same JSON the producers write.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {
		"hub.retry.initial-delay-ms=200", "hub.retry.multiplier=2", "hub.retry.max-delay-ms=1000",
		"hub.admin.username=ops", "hub.admin.password=test-admin-password",
		"spring.mail.host=localhost", "spring.mail.port=3025", "management.server.port=0" })
@Testcontainers
class HubIntegrationTest {

	@Container
	static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:3.8.0");

	@Container
	static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:16");

	@RegisterExtension
	static final GreenMailExtension MAIL = new GreenMailExtension(ServerSetupTest.SMTP).withPerMethodLifecycle(true);

	static final KeyPair SIGNING_KEYS = generateKeys();

	@DynamicPropertySource
	static void properties(DynamicPropertyRegistry registry) {
		registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
		registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
		registry.add("spring.datasource.username", POSTGRES::getUsername);
		registry.add("spring.datasource.password", POSTGRES::getPassword);
		registry.add("hub.tokens.public-key", () -> "-----BEGIN PUBLIC KEY-----\n"
				+ Base64.getMimeEncoder().encodeToString(SIGNING_KEYS.getPublic().getEncoded()) + "\n-----END PUBLIC KEY-----");
	}

	@LocalServerPort int port;
	@Autowired KafkaTemplate<String, String> kafka;
	@Autowired KafkaListenerEndpointRegistry listeners;
	@Autowired DeliveryRepository deliveries;
	@Autowired ProcessedEventRepository processed;
	@Autowired DeadLetterRepository deadLetters;
	@Autowired ObjectMapper mapper;
	@Autowired TestRestTemplate http;
	@MockBean ItineraryClient itineraries;

	private static final byte[] PDF = "%PDF-1.4 test itinerary".getBytes();

	@BeforeEach
	void setUp() throws Exception {
		// Pushes are read from the newest offset, so wait until this instance is reading the push topic.
		ContainerTestUtils.waitForAssignment(listeners.getListenerContainer(PushFanout.LISTENER_ID), 3);
		deliveries.deleteAll();
		processed.deleteAll();
		deadLetters.deleteAll();
	}

	// ---- Live push over WebSocket ----

	@Test
	void aNewVisitIsPushedLiveToThatFlatOnly() throws Exception {
		BlockingQueue<PushMessage> flat1 = subscribe(token("RESIDENT", 31, 1L));
		BlockingQueue<PushMessage> flat2 = subscribe(token("RESIDENT", 32, 2L));
		UUID eventId = UUID.randomUUID();

		kafka.send("visit.events", "1", TestEvents.visitCreated(eventId, 100, 1)).get();

		PushMessage message = flat1.poll(15, TimeUnit.SECONDS);
		assertThat(message).isNotNull();
		assertThat(message.eventId()).isEqualTo(eventId);
		assertThat(message.type()).isEqualTo("visit.created");
		assertThat(message.body()).contains("Grace Hopper").contains("A-1");
		assertThat(flat2.poll(2, TimeUnit.SECONDS)).as("another flat's resident").isNull();
	}

	@Test
	void theGatekeeperSeesTheResidentsDecisionLive() throws Exception {
		BlockingQueue<PushMessage> gatekeeper = subscribe(token("GATEKEEPER", 5, null));
		BlockingQueue<PushMessage> otherGatekeeper = subscribe(token("GATEKEEPER", 6, null));

		kafka.send("visit.events", "1", TestEvents.visitApproved(UUID.randomUUID(), 101, 1, 5)).get();

		PushMessage message = gatekeeper.poll(15, TimeUnit.SECONDS);
		assertThat(message).isNotNull();
		assertThat(message.title()).isEqualTo("Visit approved");
		assertThat(otherGatekeeper.poll(2, TimeUnit.SECONDS)).isNull();
	}

	@Test
	void websocketConnectionsNeedAValidUnexpiredTokenForTheHub() throws Exception {
		assertThatThrownBy(() -> connect(null)).isInstanceOf(ExecutionException.class);
		assertThatThrownBy(() -> connect("not-a-token")).isInstanceOf(ExecutionException.class);
		assertThatThrownBy(() -> connect(signedToken("RESIDENT", 1, 1L, "notification-hub", Instant.now().minusSeconds(60))))
			.as("expired").isInstanceOf(ExecutionException.class);
		assertThatThrownBy(() -> connect(signedToken("RESIDENT", 1, 1L, "some-other-service", Instant.now().plusSeconds(300))))
			.as("wrong audience").isInstanceOf(ExecutionException.class);
		assertThatThrownBy(() -> connect(token("ADMIN", 1, null))).as("role without notifications")
			.isInstanceOf(ExecutionException.class);
		KeyPair otherKeys = generateKeys();
		assertThatThrownBy(() -> connect(sign(otherKeys, "RESIDENT", 1, 1L, "notification-hub", Instant.now().plusSeconds(300))))
			.as("signed by someone else").isInstanceOf(ExecutionException.class);
	}

	@Test
	void clientsCanOnlySubscribeToTheirOwnQueue() throws Exception {
		StompSession session = connect(token("RESIDENT", 31, 1L));
		session.subscribe("/user/flat:2/queue/notifications", new StompSessionHandlerAdapter() {
		});
		await().atMost(Duration.ofSeconds(10)).until(() -> !session.isConnected());
	}

	// ---- Email, exactly once from the recipient's point of view ----

	@Test
	void aBookingEmailsTheItineraryOnceEvenWhenTheEventIsDeliveredTwice() throws Exception {
		when(itineraries.fetchItinerary(7L)).thenReturn(PDF);
		UUID eventId = UUID.randomUUID();
		String event = TestEvents.reservationConfirmed(eventId, 7, "ada@example.com");

		kafka.send("flight.events", "7", event).get();
		kafka.send("flight.events", "7", event).get();

		await().atMost(Duration.ofSeconds(20)).until(() -> processed.existsById(eventId));
		// Give the second copy time to be consumed and skipped.
		await().pollDelay(Duration.ofSeconds(2)).atMost(Duration.ofSeconds(5)).until(() -> true);
		MimeMessage[] received = MAIL.getReceivedMessages();
		assertThat(received).hasSize(1);
		assertThat(received[0].getAllRecipients()[0].toString()).isEqualTo("ada@example.com");
		assertThat(received[0].getSubject()).isEqualTo("Your itinerary for flight AA1");
		MimeMultipart parts = (MimeMultipart) received[0].getContent();
		assertThat(parts.getCount()).isEqualTo(2);
		assertThat(parts.getBodyPart(1).getFileName()).isEqualTo("itinerary.pdf");
		assertThat(GreenMailUtil.getBody(parts.getBodyPart(0))).contains("ref-7");
		verify(itineraries, times(1)).fetchItinerary(7L);
		assertThat(deliveries.findByEventIdOrderByIdAsc(eventId)).singleElement()
			.satisfies(d -> assertThat(d.getStatus()).isEqualTo(Delivery.Status.SENT));
	}

	// ---- Retries and dead letters ----

	@Test
	void aTemporaryFailureIsRetriedFromTheRetryTopicsUntilItWorks() throws Exception {
		when(itineraries.fetchItinerary(8L))
			.thenThrow(new ResourceAccessException("flighbooker is down"))
			.thenThrow(new ResourceAccessException("flighbooker is down"))
			.thenReturn(PDF);
		UUID eventId = UUID.randomUUID();

		kafka.send("flight.events", "8", TestEvents.reservationConfirmed(eventId, 8, "ada@example.com")).get();

		await().atMost(Duration.ofSeconds(30)).until(() -> processed.existsById(eventId));
		assertThat(MAIL.getReceivedMessages()).hasSize(1);
		Delivery delivery = deliveries.findByEventIdOrderByIdAsc(eventId).get(0);
		assertThat(delivery.getStatus()).isEqualTo(Delivery.Status.SENT);
		assertThat(delivery.getAttempts()).isEqualTo(3);
		assertThat(deadLetters.count()).isZero();
	}

	@Test
	void anEventThatKeepsFailingEndsAsADeadLetterAfterEveryRetry() throws Exception {
		when(itineraries.fetchItinerary(9L)).thenThrow(new ResourceAccessException("flighbooker is down"));
		UUID eventId = UUID.randomUUID();

		kafka.send("flight.events", "9", TestEvents.reservationConfirmed(eventId, 9, "ada@example.com")).get();

		await().atMost(Duration.ofSeconds(30)).until(() -> deadLetters.count() == 1);
		DeadLetter deadLetter = deadLetters.findAll().get(0);
		assertThat(deadLetter.getTopic()).isEqualTo("flight.events");
		assertThat(deadLetter.getMessageKey()).isEqualTo("9");
		assertThat(deadLetter.getError()).contains("flighbooker is down");
		verify(itineraries, times(4)).fetchItinerary(9L);
		assertThat(processed.existsById(eventId)).isFalse();
		assertThat(deliveries.findByEventIdOrderByIdAsc(eventId).get(0).getAttempts()).isEqualTo(4);
	}

	@Test
	void aBrokenContractSkipsTheRetriesAndExplainsWhy() throws Exception {
		String missingField = TestEvents.event(UUID.randomUUID(), "visit.created", "visitormanagement", "1",
				java.util.Map.of("visitId", 1));

		kafka.send("visit.events", "1", "{not json").get();
		kafka.send("visit.events", "1", missingField).get();

		await().atMost(Duration.ofSeconds(20)).until(() -> deadLetters.count() == 2);
		assertThat(deadLetters.findAll()).extracting(DeadLetter::getError)
			.anySatisfy(error -> assertThat(error).contains("Not valid JSON"))
			.anySatisfy(error -> assertThat(error).contains("visit.created.v1").contains("flatId"));
	}

	@Test
	void anAdminCanReplayADeadLetterOnceTheCauseIsFixed() throws Exception {
		when(itineraries.fetchItinerary(10L)).thenThrow(new PermanentFailureException("no reservation 10"));
		UUID eventId = UUID.randomUUID();
		kafka.send("flight.events", "10", TestEvents.reservationConfirmed(eventId, 10, "ada@example.com")).get();
		await().atMost(Duration.ofSeconds(20)).until(() -> deadLetters.count() == 1);
		verify(itineraries, times(1)).fetchItinerary(10L);
		long id = deadLetters.findAll().get(0).getId();

		// Fixed on the flighbooker side; the operator replays it.
		when(itineraries.fetchItinerary(anyLong())).thenReturn(PDF);
		assertThat(http.postForEntity("/admin/dead-letters/" + id + "/replay", null, String.class).getStatusCode())
			.isEqualTo(HttpStatus.UNAUTHORIZED);
		ResponseEntity<String> replay = http.withBasicAuth("ops", "test-admin-password")
			.postForEntity("/admin/dead-letters/" + id + "/replay", null, String.class);
		assertThat(replay.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);

		await().atMost(Duration.ofSeconds(20)).until(() -> processed.existsById(eventId));
		assertThat(MAIL.getReceivedMessages()).hasSize(1);
		assertThat(deadLetters.findById(id).orElseThrow().getReplayedAt()).isNotNull();
		assertThat(http.withBasicAuth("ops", "test-admin-password")
			.postForEntity("/admin/dead-letters/" + id + "/replay", null, String.class).getStatusCode())
			.isEqualTo(HttpStatus.CONFLICT);
	}

	@Test
	void theDeliveryLogIsForAdminsOnly() {
		assertThat(http.getForEntity("/admin/deliveries", String.class).getStatusCode()).isEqualTo(HttpStatus.UNAUTHORIZED);
		assertThat(http.withBasicAuth("ops", "wrong").getForEntity("/admin/deliveries", String.class).getStatusCode())
			.isEqualTo(HttpStatus.UNAUTHORIZED);
		assertThat(http.withBasicAuth("ops", "test-admin-password")
			.exchange("/admin/deliveries", HttpMethod.GET, HttpEntity.EMPTY, String.class).getStatusCode())
			.isEqualTo(HttpStatus.OK);
		assertThat(http.getForEntity("/livez", String.class).getStatusCode()).isEqualTo(HttpStatus.OK);
		assertThat(http.getForEntity("/readyz", String.class).getStatusCode()).isEqualTo(HttpStatus.OK);
	}

	// ---- helpers ----

	private BlockingQueue<PushMessage> subscribe(String token) throws Exception {
		BlockingQueue<PushMessage> received = new LinkedBlockingQueue<>();
		StompSession session = connect(token);
		session.subscribe("/user/queue/notifications", new StompFrameHandler() {
			@Override
			public Type getPayloadType(StompHeaders headers) {
				return PushMessage.class;
			}

			@Override
			public void handleFrame(StompHeaders headers, Object payload) {
				received.add((PushMessage) payload);
			}
		});
		// SUBSCRIBE is asynchronous; let the broker register it before the test publishes.
		Thread.sleep(500);
		return received;
	}

	private StompSession connect(String token) throws Exception {
		WebSocketStompClient client = new WebSocketStompClient(new StandardWebSocketClient());
		MappingJackson2MessageConverter converter = new MappingJackson2MessageConverter();
		converter.setObjectMapper(mapper);
		client.setMessageConverter(converter);
		StompHeaders headers = new StompHeaders();
		if (token != null) {
			headers.add("Authorization", "Bearer " + token);
		}
		return client.connectAsync("ws://localhost:" + port + "/ws", new WebSocketHttpHeaders(), headers,
				new StompSessionHandlerAdapter() {
				}).get(10, TimeUnit.SECONDS);
	}

	private static String token(String role, long userId, Long flatId) throws Exception {
		return signedToken(role, userId, flatId, "notification-hub", Instant.now().plusSeconds(300));
	}

	private static String signedToken(String role, long userId, Long flatId, String audience, Instant expires)
			throws Exception {
		return sign(SIGNING_KEYS, role, userId, flatId, audience, expires);
	}

	private static String sign(KeyPair keys, String role, long userId, Long flatId, String audience, Instant expires)
			throws Exception {
		JWTClaimsSet.Builder claims = new JWTClaimsSet.Builder()
			.issuer("visitormanagement")
			.audience(audience)
			.subject(String.valueOf(userId))
			.claim("role", role)
			.issueTime(java.util.Date.from(Instant.now().minusSeconds(5)))
			.expirationTime(java.util.Date.from(expires));
		if (flatId != null) {
			claims.claim("flatId", flatId);
		}
		SignedJWT jwt = new SignedJWT(new JWSHeader(JWSAlgorithm.RS256), claims.build());
		jwt.sign(new RSASSASigner((RSAPrivateKey) keys.getPrivate()));
		return jwt.serialize();
	}

	private static KeyPair generateKeys() {
		try {
			KeyPairGenerator generator = KeyPairGenerator.getInstance("RSA");
			generator.initialize(2048);
			return generator.generateKeyPair();
		}
		catch (Exception e) {
			throw new IllegalStateException(e);
		}
	}
}

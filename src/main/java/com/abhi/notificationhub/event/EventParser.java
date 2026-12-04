package com.abhi.notificationhub.event;

import java.io.IOException;
import java.io.InputStream;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;

import org.springframework.core.io.ClassPathResource;
import org.springframework.stereotype.Component;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.networknt.schema.JsonSchema;
import com.networknt.schema.JsonSchemaFactory;
import com.networknt.schema.SchemaValidatorsConfig;
import com.networknt.schema.SpecVersion;
import com.networknt.schema.ValidationMessage;

/**
 * Turns a Kafka message into an {@link EventEnvelope}, enforcing the contract in two steps: the
 * envelope against {@code schemas/envelope.schema.json}, then {@code data} against the schema for its
 * type and version, for example {@code schemas/visit.created.v1.json}.
 *
 * <p>A message that fails either check throws {@link InvalidEventException}: retrying would fail the
 * same way, so it goes to the dead-letter topic with the reason.
 */
@Component
public class EventParser {

	private static final SchemaValidatorsConfig CONFIG = SchemaValidatorsConfig.builder()
		.formatAssertionsEnabled(true)
		.build();

	private final ObjectMapper mapper;
	private final JsonSchemaFactory factory = JsonSchemaFactory.getInstance(SpecVersion.VersionFlag.V202012);
	private final JsonSchema envelopeSchema;
	private final Map<String, Optional<JsonSchema>> dataSchemas = new ConcurrentHashMap<>();

	public EventParser(ObjectMapper mapper) {
		this.mapper = mapper;
		this.envelopeSchema = load("schemas/envelope.schema.json")
			.orElseThrow(() -> new IllegalStateException("schemas/envelope.schema.json is missing"));
	}

	public EventEnvelope parse(String message) {
		if (message == null || message.isBlank()) {
			throw new InvalidEventException("Empty message");
		}
		JsonNode node;
		try {
			node = mapper.readTree(message);
		}
		catch (JsonProcessingException e) {
			throw new InvalidEventException("Not valid JSON: " + e.getOriginalMessage());
		}
		check(envelopeSchema, node, "envelope");

		String type = node.get("type").asText();
		int version = node.get("version").asInt();
		String key = type + ".v" + version;
		JsonSchema dataSchema = dataSchemas.computeIfAbsent(key, k -> load("schemas/" + k + ".json"))
			.orElseThrow(() -> new InvalidEventException("No contract for " + key));
		check(dataSchema, node.get("data"), key);

		try {
			return mapper.treeToValue(node, EventEnvelope.class);
		}
		catch (JsonProcessingException e) {
			throw new InvalidEventException("Could not read the envelope: " + e.getOriginalMessage());
		}
	}

	private static void check(JsonSchema schema, JsonNode node, String what) {
		Set<ValidationMessage> errors = schema.validate(node);
		if (!errors.isEmpty()) {
			String reasons = errors.stream().map(ValidationMessage::getMessage).sorted().collect(Collectors.joining("; "));
			throw new InvalidEventException("Breaks the " + what + " contract: " + reasons);
		}
	}

	private Optional<JsonSchema> load(String path) {
		ClassPathResource resource = new ClassPathResource(path);
		if (!resource.exists()) {
			return Optional.empty();
		}
		try (InputStream in = resource.getInputStream()) {
			return Optional.of(factory.getSchema(in, CONFIG));
		}
		catch (IOException e) {
			throw new IllegalStateException("Could not read " + path, e);
		}
	}
}

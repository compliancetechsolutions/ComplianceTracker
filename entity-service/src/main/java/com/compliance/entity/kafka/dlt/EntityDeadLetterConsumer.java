
package com.compliance.entity.kafka.dlt;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.stereotype.Service;

import com.compliance.common.kafka.constants.KafkaTopics;
import com.compliance.common.kafka.dlt.BaseDeadLetterConsumer;
import com.compliance.common.kafka.event.EntityEvent;
import com.compliance.common.kafka.event.FailedEventFactory;
import com.compliance.common.kafka.repository.FailedEventRepository;
import com.fasterxml.jackson.databind.ObjectMapper;

import lombok.extern.slf4j.Slf4j;

@Slf4j
@Service
public class EntityDeadLetterConsumer extends BaseDeadLetterConsumer<EntityEvent> {

	private final ObjectMapper objectMapper;

	public EntityDeadLetterConsumer(FailedEventRepository failedEventRepository, FailedEventFactory failedEventFactory,
			ObjectMapper objectMapper) {

		super(failedEventRepository, failedEventFactory, "entity-service");

		if (objectMapper == null) {
			throw new IllegalArgumentException("ObjectMapper must not be null");
		}

		this.objectMapper = objectMapper;
	}

	// =========================================================
	// ENTITY EVENT DLT LISTENER
	// RAW BYTE[] CONSUMPTION
	// =========================================================

	@KafkaListener(topics = KafkaTopics.ENTITY_EVENTS_DLT, groupId = KafkaTopics.ENTITY_DLT_GROUP, containerFactory = "dltKafkaListenerContainerFactory")
	public void consume(ConsumerRecord<String, byte[]> record) {

		if (record == null) {
			throw new IllegalArgumentException("DLT ConsumerRecord must not be null");
		}

		String dltTopic = record.topic();

		int dltPartition = record.partition();

		long dltOffset = record.offset();

		byte[] rawPayload = record.value();

		Headers headers = record.headers();

		log.error("[ENTITY-DLT] Record received. " + "topic={}, partition={}, offset={}, key={}, payloadSize={}",
				dltTopic, dltPartition, dltOffset, record.key(), rawPayload != null ? rawPayload.length : 0);

		// -----------------------------------------------------
		// ORIGINAL KAFKA METADATA
		// -----------------------------------------------------

		String originalTopic = readStringHeader(headers, KafkaHeaders.DLT_ORIGINAL_TOPIC);

		Integer originalPartition = readIntHeader(headers, KafkaHeaders.DLT_ORIGINAL_PARTITION);

		Long originalOffset = readLongHeader(headers, KafkaHeaders.DLT_ORIGINAL_OFFSET);

		/*
		 * Use original source coordinates only when all three original metadata values
		 * are available.
		 *
		 * Otherwise use the DLT record's own coordinates.
		 */
		boolean originalCoordinatesAvailable = originalTopic != null && originalPartition != null
				&& originalOffset != null && !originalTopic.isBlank() && originalPartition >= 0 && originalOffset >= 0;

		String persistenceTopic;
		int persistencePartition;
		long persistenceOffset;

		if (originalCoordinatesAvailable) {

			persistenceTopic = originalTopic;
			persistencePartition = originalPartition;
			persistenceOffset = originalOffset;

		} else {

			persistenceTopic = dltTopic;
			persistencePartition = dltPartition;
			persistenceOffset = dltOffset;

			log.warn(
					"[ENTITY-DLT] Original coordinates unavailable. "
							+ "Using DLT coordinates. topic={}, partition={}, offset={}",
					dltTopic, dltPartition, dltOffset);
		}

		// -----------------------------------------------------
		// ORIGINAL EXCEPTION METADATA
		// -----------------------------------------------------

		String exceptionClass = readStringHeader(headers, KafkaHeaders.DLT_EXCEPTION_FQCN);

		String exceptionMessage = readStringHeader(headers, KafkaHeaders.DLT_EXCEPTION_MESSAGE);

		String causeClass = readStringHeader(headers, KafkaHeaders.DLT_EXCEPTION_CAUSE_FQCN);

		String diagnosticMessage = "Original DLT failure. " + "dltTopic=" + dltTopic + ", dltPartition=" + dltPartition
				+ ", dltOffset=" + dltOffset + ", originalTopic=" + originalTopic + ", exceptionClass=" + exceptionClass
				+ ", causeClass=" + causeClass + ", exceptionMessage=" + exceptionMessage;

		// -----------------------------------------------------
		// RAW PAYLOAD VALIDATION
		// -----------------------------------------------------

		if (rawPayload == null || rawPayload.length == 0) {

			Throwable failure = new IllegalArgumentException("DLT payload is null or empty. " + diagnosticMessage);

			logMalformedDlt(persistenceTopic, rawPayload, persistencePartition, persistenceOffset, failure);

			return;
		}

		// -----------------------------------------------------
		// JSON DESERIALIZATION
		// -----------------------------------------------------

		final EntityEvent event;

		try {

			event = objectMapper.readValue(rawPayload, EntityEvent.class);

			if (event == null) {
				throw new IOException("Deserialized EntityEvent is null");
			}

		} catch (IOException | IllegalArgumentException ex) {

			/*
			 * JSON parsing failed. Preserve the original bytes instead of discarding the
			 * record or repeatedly attempting JSON parsing.
			 */
			Throwable failure = new IllegalStateException("Unable to deserialize EntityEvent. " + diagnosticMessage,
					ex);

			logMalformedDlt(persistenceTopic, rawPayload, persistencePartition, persistenceOffset, failure);

			return;
		}

		// -----------------------------------------------------
		// EVENT ID VALIDATION
		// -----------------------------------------------------

		if (event.getEventId() == null) {

			Throwable failure = new IllegalArgumentException(
					"Deserialized EntityEvent does not contain eventId. " + diagnosticMessage);

			logMalformedDlt(persistenceTopic, rawPayload, persistencePartition, persistenceOffset, failure);

			return;
		}

		// -----------------------------------------------------
		// VALID EVENT - EXISTING PERSISTENCE FLOW
		// -----------------------------------------------------

		Throwable failure = new IllegalStateException(diagnosticMessage);

		/*
		 * IMPORTANT: This persistence call is outside the deserialization try/catch.
		 * Database failures must propagate to the DLT DefaultErrorHandler for retry.
		 */
		logDlt(persistenceTopic, event, persistencePartition, persistenceOffset, failure);

		log.info("[ENTITY-DLT] Valid failed event persisted. " + "eventId={}, topic={}, partition={}, offset={}",
				event.getEventId(), persistenceTopic, persistencePartition, persistenceOffset);
	}

	// =========================================================
	// KAFKA HEADER HELPERS
	// =========================================================

	private String readStringHeader(Headers headers, String headerName) {

		Header header = headers.lastHeader(headerName);

		if (header == null || header.value() == null) {
			return null;
		}

		return new String(header.value(), StandardCharsets.UTF_8);
	}

	private Integer readIntHeader(Headers headers, String headerName) {

		Header header = headers.lastHeader(headerName);

		if (header == null || header.value() == null) {
			return null;
		}

		byte[] value = header.value();

		try {

			if (value.length == Integer.BYTES) {
				return ByteBuffer.wrap(value).getInt();
			}

			return Integer.valueOf(new String(value, StandardCharsets.UTF_8));

		} catch (NumberFormatException ex) {

			log.warn("[ENTITY-DLT] Invalid integer header: {}", headerName);

			return null;
		}
	}

	private Long readLongHeader(Headers headers, String headerName) {

		Header header = headers.lastHeader(headerName);

		if (header == null || header.value() == null) {
			return null;
		}

		byte[] value = header.value();

		try {

			if (value.length == Long.BYTES) {
				return ByteBuffer.wrap(value).getLong();
			}

			return Long.valueOf(new String(value, StandardCharsets.UTF_8));

		} catch (NumberFormatException ex) {

			log.warn("[ENTITY-DLT] Invalid long header: {}", headerName);

			return null;
		}
	}
}

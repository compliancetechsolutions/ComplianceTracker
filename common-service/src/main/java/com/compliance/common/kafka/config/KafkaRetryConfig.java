package com.compliance.common.kafka.config;

import org.apache.kafka.common.TopicPartition;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.ExponentialBackOff;

import com.compliance.common.kafka.constants.KafkaTopics;

/**
 * Central Kafka retry and dead-letter configuration.
 *
 * <p>
 * This configuration provides the common Kafka error handler used by the
 * provider-specific Kafka listener adapters and service-specific Kafka listener
 * container factories.
 *
 * <p>
 * Retry policy:
 * <ul>
 * <li>Initial retry delay: 1 second</li>
 * <li>Multiplier: 2x</li>
 * <li>Maximum retry delay: 10 seconds</li>
 * <li>Maximum elapsed retry time: approximately 15 seconds</li>
 * </ul>
 *
 * <p>
 * After retries are exhausted, the record is published to:
 *
 * <pre>
 * original - topic.DLT
 * </pre>
 */
@Configuration
public class KafkaRetryConfig {

	private static final long INITIAL_INTERVAL_MS = 1_000L;

	private static final double MULTIPLIER = 2.0D;

	private static final long MAX_INTERVAL_MS = 10_000L;

	private static final long MAX_ELAPSED_MS = 15_000L;

	/**
	 * Creates the common Kafka error handler.
	 *
	 * @param kafkaTemplate shared Kafka producer template
	 * @return common Kafka error handler
	 */
	@Bean
	public DefaultErrorHandler kafkaCommonErrorHandler(KafkaTemplate<String, Object> kafkaTemplate) {

		ExponentialBackOff backOff = new ExponentialBackOff();

		backOff.setInitialInterval(INITIAL_INTERVAL_MS);
		backOff.setMultiplier(MULTIPLIER);
		backOff.setMaxInterval(MAX_INTERVAL_MS);
		backOff.setMaxElapsedTime(MAX_ELAPSED_MS);

		DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(kafkaTemplate,
				(record, exception) -> new TopicPartition(record.topic() + KafkaTopics.DLT_SUFFIX, record.partition()));

		DefaultErrorHandler handler = new DefaultErrorHandler(recoverer, backOff);

		// =========================================================
		// NON-RETRYABLE EXCEPTIONS
		// =========================================================

		handler.addNotRetryableExceptions(IllegalArgumentException.class,
				org.springframework.kafka.support.serializer.DeserializationException.class);

		return handler;
	}
}
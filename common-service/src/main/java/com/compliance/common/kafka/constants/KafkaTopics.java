package com.compliance.common.kafka.constants;

/**
 * Central registry of all Kafka topic names and consumer groups used across the
 * Compliance Platform.
 *
 * <p>
 * Naming Convention:
 * <ul>
 * <li>Main Topic: <domain>-<action></li>
 * <li>DLT Topic: <main-topic>.DLT</li>
 * <li>Consumer Group: <service>-group</li>
 * <li>DLT Consumer Group: <service>-dlt-group</li>
 * </ul>
 */
public final class KafkaTopics {

	private KafkaTopics() {
	}

	// =========================================================
	// MAIN TOPICS
	// =========================================================

	public static final String USER_EVENTS = "user-events";

	public static final String ENTITY_EVENTS = "entity-events";

	public static final String INVESTOR_ENTITY_EVENTS = "investor-entity-event";

	public static final String REPRESENTATIVE_ENTITY_EVENTS = "representative-entity-event";

	public static final String NOTIFICATION_EVENTS = "notification-events";

	public static final String WORKFLOW_TASK = "workflow-task";

	// =========================================================
	// DEAD LETTER TOPICS
	// Platform convention: <main-topic>.DLT
	// =========================================================

	public static final String DLT_SUFFIX = ".DLT";

	public static final String LEGACY_DLT_SUFFIX = "-dlt";

	public static final String USER_EVENTS_DLT = USER_EVENTS + DLT_SUFFIX;

	public static final String ENTITY_EVENTS_DLT = ENTITY_EVENTS + DLT_SUFFIX;

	public static final String INVESTOR_ENTITY_EVENTS_DLT = INVESTOR_ENTITY_EVENTS + DLT_SUFFIX;

	public static final String REPRESENTATIVE_ENTITY_EVENTS_DLT = REPRESENTATIVE_ENTITY_EVENTS + DLT_SUFFIX;

	public static final String NOTIFICATION_EVENTS_DLT = NOTIFICATION_EVENTS + DLT_SUFFIX;

	// Legacy topic retained for backward compatibility.
	public static final String USER_EVENTS_DLT_LEGACY = USER_EVENTS + LEGACY_DLT_SUFFIX;

	// =========================================================
	// CONSUMER GROUPS
	// =========================================================

	public static final String AUTH_GROUP = "auth-service-group";

	public static final String ENTITY_GROUP = "entity-service-group";

	public static final String COMPLIANCE_GROUP = "compliance-service-group";

	public static final String NOTIFICATION_GROUP = "notification-service-group";

	public static final String COMPLIANCE_INVESTOR_GROUP = "compliance_investor_group";

	public static final String COMPLIANCE_REPRESENTATIVE_GROUP = "compliance_representative_group";

	// =========================================================
	// DEAD LETTER CONSUMER GROUPS
	// =========================================================

	public static final String AUTH_DLT_GROUP = "auth-dlt-group";

	public static final String ENTITY_DLT_GROUP = "entity-dlt-group";

	public static final String COMPLIANCE_DLT_GROUP = "compliance-dlt-group";

	public static final String NOTIFICATION_DLT_GROUP = "notification-dlt-group";
}
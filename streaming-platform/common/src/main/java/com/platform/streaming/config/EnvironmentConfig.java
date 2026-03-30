package com.platform.streaming.config;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Reads and validates all cluster startup environment properties.
 * Fail-fast at startup if required properties are missing.
 */
public class EnvironmentConfig {

    private static final Logger log = LoggerFactory.getLogger(EnvironmentConfig.class);

    // ── Kafka ─────────────────────────────────────────────────────────────────
    public static final String KAFKA_BOOTSTRAP_SERVERS  = getRequired("KAFKA_BOOTSTRAP_SERVERS");
    public static final String RAW_KAFKA_TOPIC          = getOptional("RAW_KAFKA_TOPIC", "platform-raw-events");
    public static final String NON_PROD_FANOUT_TOPIC    = getOptional("NON_PROD_FANOUT_TOPIC", "platform-nonprod-events");

    // ── Cluster identity ──────────────────────────────────────────────────────
    public static final String CLUSTER_ID               = getRequired("CLUSTER_ID");
    public static final String CLUSTER_CLOUD_TYPE       = getRequired("CLUSTER_CLOUD_TYPE"); // azure|aws|gcp
    public static final boolean THROTTLE_ENABLED        = Boolean.parseBoolean(
                                                            getOptional("THROTTLE_ENABLED", "true"));

    // ── Config services ───────────────────────────────────────────────────────
    public static final String CONFIG_SERVICE_A_BASE_URL = getOptional("CONFIG_SERVICE_A_BASE_URL", "");
    public static final String CONFIG_SERVICE_B_BASE_URL = getRequired("CONFIG_SERVICE_B_BASE_URL");

    // ── Credential service ────────────────────────────────────────────────────
    public static final String CREDENTIAL_SERVICE_BASE_URL = getOptional("CREDENTIAL_SERVICE_BASE_URL", "");
    /**
     * SECURITY: never log this value.
     * Used as Bearer token to authenticate to the Credential Service.
     */
    public static final String PLATFORM_MASTER_TOKEN    = getOptional("PLATFORM_MASTER_TOKEN", "");

    // ── Encryption ────────────────────────────────────────────────────────────
    /** Fallback encryption key for orgs with no custom org_encryption_key. NEVER LOG. */
    public static final String PLATFORM_GLOBAL_ENCRYPTION_KEY =
                                    getOptional("PLATFORM_GLOBAL_ENCRYPTION_KEY", "");

    // ── Defaults ──────────────────────────────────────────────────────────────
    public static final long DEFAULT_SANDBOX_CAPACITY_PER_SEC =
                                Long.parseLong(getOptional("DEFAULT_SANDBOX_CAPACITY_PER_SEC", "5000"));

    // ── Storage ───────────────────────────────────────────────────────────────
    public static final String CHECKPOINT_BASE_PATH     = getRequired("CHECKPOINT_BASE_PATH");

    // ── Observability ─────────────────────────────────────────────────────────
    public static final String PROMETHEUS_PUSHGATEWAY_URL =
                                    getRequired("PROMETHEUS_PUSHGATEWAY_URL");

    // ── Redis ─────────────────────────────────────────────────────────────────
    public static final String REDIS_URL                = getRequired("REDIS_URL");

    // ── Streaming ─────────────────────────────────────────────────────────────
    public static final int TRIGGER_INTERVAL_SECONDS    = Integer.parseInt(
                                    getOptional("TRIGGER_INTERVAL_SECONDS", "30"));

    // ── Helpers ───────────────────────────────────────────────────────────────
    private static String getRequired(String key) {
        String value = System.getenv(key);
        if (value == null || value.isBlank()) {
            throw new IllegalStateException(
                "Required environment property missing: " + key +
                ". Cannot start without it.");
        }
        return value;
    }

    private static String getOptional(String key, String defaultValue) {
        String value = System.getenv(key);
        return (value != null && !value.isBlank()) ? value : defaultValue;
    }

    /**
     * Log all non-sensitive config at startup for debugging.
     * Sensitive values (PLATFORM_MASTER_TOKEN, PLATFORM_GLOBAL_ENCRYPTION_KEY)
     * are intentionally excluded.
     */
    public static void logStartupConfig() {
        log.info("{\"event\":\"startup_config\"," +
            "\"cluster_id\":\"{}\"," +
            "\"cluster_cloud_type\":\"{}\"," +
            "\"throttle_enabled\":{}," +
            "\"raw_kafka_topic\":\"{}\"," +
            "\"non_prod_fanout_topic\":\"{}\"," +
            "\"checkpoint_base_path\":\"{}\"," +
            "\"default_capacity_per_sec\":{}," +
            "\"trigger_interval_seconds\":{}}",
            CLUSTER_ID, CLUSTER_CLOUD_TYPE, THROTTLE_ENABLED,
            RAW_KAFKA_TOPIC, NON_PROD_FANOUT_TOPIC,
            CHECKPOINT_BASE_PATH, DEFAULT_SANDBOX_CAPACITY_PER_SEC,
            TRIGGER_INTERVAL_SECONDS);
    }
}

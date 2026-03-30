package com.platform.streaming.job2;

import com.platform.streaming.config.ConfigServiceClient;
import com.platform.streaming.config.EnvironmentConfig;
import com.platform.streaming.metrics.PlatformMetrics;
import com.platform.streaming.model.ClusterCapacityConfig;
import com.platform.streaming.model.PlatformEvent;
import com.platform.streaming.redis.PlatformRedisClient;
import com.platform.streaming.redis.PlatformRedisClient.ThrottleState;
import org.apache.spark.sql.*;
import org.apache.spark.sql.streaming.StreamingQuery;
import org.apache.spark.sql.streaming.Trigger;
import org.apache.spark.sql.types.DataTypes;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

import static org.apache.spark.sql.functions.*;

/**
 * Spark Job 2 — Fan-In and Throttle
 *
 * Responsibilities:
 * 1. Subscribe to all per-org Kafka topics for this cluster (production)
 *    OR the shared fat topic (non-production, THROTTLE_ENABLED=false)
 * 2. Measure cluster throughput per trigger
 * 3. Apply per-sandbox throttle when both conditions are met (production only):
 *    - Cluster utilization >= 75%
 *    - Sandbox rolling average > configured capacity (from Redis)
 * 4. Publish pre-throttled events to fan-in Kafka topic
 * 5. Support query restart for new org onboarding (no cluster restart needed)
 *
 * Throttle lifecycle:
 * - Minimum 5-minute duration (configurable via Config Service B)
 * - State persisted in Redis — survives query restarts
 * - Lifts when both conditions clear AND minimum duration elapsed
 *
 * Runs on: Databricks Runtime 17.3 LTS (Apache Spark 4.0.0)
 */
public class FanInJob {

    private static final Logger log = LoggerFactory.getLogger(FanInJob.class);

    private static ConfigServiceClient configClient;
    private static PlatformRedisClient redisClient;
    private static PlatformMetrics     metrics;
    private static SparkSession        spark;

    /** Active streaming query — replaced on query restart. */
    private static volatile StreamingQuery streamingQuery;

    /**
     * In-memory fallback throttle state.
     * Used when Redis is unavailable.
     * Key: org_id:sandbox_id → is_over_capacity (last known)
     */
    private static final ConcurrentHashMap<String, Boolean> lastKnownOverCapacity
        = new ConcurrentHashMap<>();

    public static void main(String[] args) throws Exception {
        log.info("{\"event\":\"job2_starting\",\"cluster_id\":\"{}\",\"throttle_enabled\":{}}",
            EnvironmentConfig.CLUSTER_ID, EnvironmentConfig.THROTTLE_ENABLED);
        EnvironmentConfig.logStartupConfig();

        // ── Initialize clients ─────────────────────────────────────────────
        String checkpointConfigDir = EnvironmentConfig.CHECKPOINT_BASE_PATH
            + "/" + EnvironmentConfig.CLUSTER_ID + "/config";

        configClient = new ConfigServiceClient(
            EnvironmentConfig.CONFIG_SERVICE_A_BASE_URL,
            EnvironmentConfig.CONFIG_SERVICE_B_BASE_URL,
            EnvironmentConfig.CLUSTER_ID,
            EnvironmentConfig.DEFAULT_SANDBOX_CAPACITY_PER_SEC,
            checkpointConfigDir
        );
        configClient.initialize();

        redisClient = new PlatformRedisClient(EnvironmentConfig.REDIS_URL);

        metrics = new PlatformMetrics(
            EnvironmentConfig.PROMETHEUS_PUSHGATEWAY_URL,
            "job2-fanin",
            EnvironmentConfig.CLUSTER_ID
        );

        spark = SparkSession.builder()
            .appName("job2-fanin-" + EnvironmentConfig.CLUSTER_ID)
            .getOrCreate();
        spark.sparkContext().setLogLevel("WARN");

        // Start initial streaming query
        startStreamingQuery();
        log.info("{\"event\":\"job2_started\"}");
    }

    /**
     * Start (or restart) the streaming query.
     * Called at startup and when triggered by the platform management API
     * for new org onboarding. Gracefully stops the current query first.
     */
    public static synchronized void startStreamingQuery() throws Exception {
        // Gracefully stop existing query if running
        if (streamingQuery != null && streamingQuery.isActive()) {
            log.info("{\"event\":\"job2_query_stopping_for_restart\"}");
            streamingQuery.stop();
            log.info("{\"event\":\"job2_query_stopped\"}");
        }

        // Refresh config to get latest org topic list
        configClient.refreshIfDue();

        ClusterCapacityConfig clusterCap = configClient.getClusterCapacityConfig();

        // Build topic subscription based on throttle mode
        String topics;
        if (EnvironmentConfig.THROTTLE_ENABLED) {
            // Production: subscribe to per-org topics for this cluster
            topics = configClient.getOrgTopicsForCluster();
            if (topics.isBlank()) {
                log.warn("{\"event\":\"no_org_topics_found_for_cluster\"," +
                    "\"cluster_id\":\"{}\"}", EnvironmentConfig.CLUSTER_ID);
                topics = "__placeholder__"; // Avoid empty subscribe
            }
        } else {
            // Non-production: subscribe to shared fat topic
            topics = EnvironmentConfig.NON_PROD_FANOUT_TOPIC;
        }

        // maxOffsetsPerTrigger = cluster ceiling (total events per 30s trigger)
        long maxOffsets = clusterCap.getMaxThroughputPerSec()
            * EnvironmentConfig.TRIGGER_INTERVAL_SECONDS;

        String checkpointPath = EnvironmentConfig.CHECKPOINT_BASE_PATH
            + "/" + EnvironmentConfig.CLUSTER_ID + "/job2-fanin";

        Dataset<Row> events = spark.readStream()
            .format("kafka")
            .option("kafka.bootstrap.servers", EnvironmentConfig.KAFKA_BOOTSTRAP_SERVERS)
            .option("subscribe", topics)
            .option("kafka.group.id", "platform-job2-fanin-" + EnvironmentConfig.CLUSTER_ID)
            .option("maxOffsetsPerTrigger", maxOffsets)
            .option("startingOffsets", "latest")
            .option("failOnDataLoss", "false")
            .load()
            .select(from_json(
                col("value").cast(DataTypes.StringType),
                PlatformEvent.SCHEMA
            ).alias("event"))
            .select("event.*");

        streamingQuery = events.writeStream()
            .trigger(Trigger.ProcessingTime(
                EnvironmentConfig.TRIGGER_INTERVAL_SECONDS + " seconds"))
            .option("checkpointLocation", checkpointPath)
            .foreachBatch((VoidFunction2<Dataset<Row>, Long>) FanInJob::processBatch)
            .start();

        log.info("{\"event\":\"job2_query_started\",\"topics\":\"{}\",\"max_offsets\":{}}",
            topics, maxOffsets);

        streamingQuery.awaitTermination();
    }

    // ── foreachBatch ──────────────────────────────────────────────────────────

    static void processBatch(Dataset<Row> batchDF, long batchId) {
        Instant batchStart = Instant.now();

        try {
            // Step 1 — Refresh configs (non-blocking)
            configClient.refreshIfDue();

            // Step 2 — Measure cluster throughput
            long totalEvents   = batchDF.count();
            double eventsPerSec = (double) totalEvents / EnvironmentConfig.TRIGGER_INTERVAL_SECONDS;
            ClusterCapacityConfig clusterCap = configClient.getClusterCapacityConfig();
            double utilizationPct = eventsPerSec / clusterCap.getMaxThroughputPerSec() * 100.0;

            metrics.clusterUtilizationPct
                .labels(EnvironmentConfig.CLUSTER_ID).set(utilizationPct);
            metrics.clusterThroughputEventsPerSec
                .labels(EnvironmentConfig.CLUSTER_ID).set(eventsPerSec);

            log.debug("{\"event\":\"job2_batch_metrics\",\"batch_id\":{}," +
                "\"total_events\":{},\"events_per_sec\":{},\"utilization_pct\":{}}",
                batchId, totalEvents, eventsPerSec, utilizationPct);

            // Step 3 — Apply throttle (production only) or pass through (non-prod)
            Dataset<Row> permitted;
            if (EnvironmentConfig.THROTTLE_ENABLED) {
                permitted = applyThrottle(batchDF, utilizationPct, clusterCap);
            } else {
                // Non-production: no throttle — pass all events
                permitted = batchDF;
            }

            // Step 4 — Write permitted events to fan-in topic
            if (!permitted.isEmpty()) {
                writeToFaninTopic(permitted);
            }

            // Step 5 — Publish processed metrics
            publishProcessedMetrics(permitted);

        } catch (Exception e) {
            log.error("{\"event\":\"job2_batch_error\",\"batch_id\":{},\"error\":\"{}\"}",
                batchId, e.getMessage(), e);
        } finally {
            long durationMs = Duration.between(batchStart, Instant.now()).toMillis();
            metrics.faninBatchDurationMs
                .labels(EnvironmentConfig.CLUSTER_ID).set(durationMs);
            metrics.redisAvailable
                .labels(EnvironmentConfig.CLUSTER_ID).set(redisClient.isAvailable() ? 1 : 0);
            metrics.push();
        }
    }

    // ── Throttle logic ────────────────────────────────────────────────────────

    private static Dataset<Row> applyThrottle(Dataset<Row> batchDF,
                                               double utilizationPct,
                                               ClusterCapacityConfig clusterCap) {
        boolean clusterCondition = utilizationPct >= clusterCap.getThrottleThresholdPct();

        if (!clusterCondition) {
            // Cluster below threshold — check for throttle lifts
            updateThrottleLifts(batchDF, clusterCap);
            return batchDF;
        }

        // Cluster at or above threshold — apply per-sandbox throttle
        // Get distinct org+sandbox combinations in this batch
        List<Row> sandboxCombos = batchDF
            .select("org_id", "sandbox_id")
            .distinct()
            .collectAsList();

        List<Dataset<Row>> permittedParts = new ArrayList<>();
        long totalThrottled = 0;

        for (Row combo : sandboxCombos) {
            String orgId     = combo.getString(0);
            String sandboxId = combo.getString(1);
            String key       = orgId + ":" + sandboxId;

            Dataset<Row> sandboxEvents = batchDF.filter(
                col("org_id").equalTo(orgId)
                    .and(col("sandbox_id").equalTo(sandboxId))
            );

            // Read capacity state from Redis
            boolean isOverCapacity = readIsOverCapacity(orgId, sandboxId, key);

            if (!isOverCapacity) {
                // Sandbox within capacity — pass all events
                permittedParts.add(sandboxEvents);
                continue;
            }

            // Both conditions met — throttle this sandbox
            long sandboxCapacity = readConfiguredCapacity(orgId, sandboxId);
            long allowedPerTrigger = sandboxCapacity * EnvironmentConfig.TRIGGER_INTERVAL_SECONDS;
            long actualCount = sandboxEvents.count();

            Dataset<Row> throttled = sandboxEvents.limit((int) Math.min(allowedPerTrigger, Integer.MAX_VALUE));
            long throttledCount = actualCount - Math.min(actualCount, allowedPerTrigger);
            totalThrottled += throttledCount;

            // Activate throttle in Redis (idempotent — only sets start time on first activation)
            redisClient.activateThrottle(orgId, sandboxId);

            // Update metrics
            metrics.sandboxThrottleActive
                .labels(orgId, sandboxId, EnvironmentConfig.CLUSTER_ID).set(1);
            if (throttledCount > 0) {
                metrics.throttledEventsTotal
                    .labels(orgId, sandboxId, EnvironmentConfig.CLUSTER_ID).inc(throttledCount);
            }

            // Calculate throttle duration for metrics
            ThrottleState state = redisClient.readThrottleState(orgId, sandboxId);
            if (state != null) {
                long durationSecs = Duration.between(state.getThrottleStartTime(), Instant.now()).getSeconds();
                metrics.sandboxThrottleDurationSeconds
                    .labels(orgId, sandboxId, EnvironmentConfig.CLUSTER_ID).set(durationSecs);
            }

            permittedParts.add(throttled);
        }

        if (totalThrottled > 0) {
            log.info("{\"event\":\"throttle_applied\",\"total_throttled\":{},\"utilization_pct\":{}}",
                totalThrottled, utilizationPct);
        }

        return unionAll(permittedParts, batchDF);
    }

    /** Check if sandbox is over capacity — reads from Redis, falls back to in-memory. */
    private static boolean readIsOverCapacity(String orgId, String sandboxId, String key) {
        try {
            Map<String, Object> state = redisClient.readCapacityState(orgId, sandboxId);
            if (state.isEmpty()) return false;
            boolean isOver = Boolean.parseBoolean(state.get("is_over_capacity").toString());
            lastKnownOverCapacity.put(key, isOver); // Update in-memory fallback
            return isOver;
        } catch (Exception e) {
            metrics.redisReadFailureTotal.labels(EnvironmentConfig.CLUSTER_ID).inc();
            log.warn("{\"event\":\"redis_read_failed\",\"key\":\"{}\",\"fallback\":\"in_memory\"}", key);
            return lastKnownOverCapacity.getOrDefault(key, false);
        }
    }

    /** Read configured capacity from Redis capacity state. */
    private static long readConfiguredCapacity(String orgId, String sandboxId) {
        try {
            Map<String, Object> state = redisClient.readCapacityState(orgId, sandboxId);
            if (state.containsKey("configured_capacity")) {
                return Long.parseLong(state.get("configured_capacity").toString());
            }
        } catch (Exception ignored) {}
        return configClient.getSandboxCapacityOrDefault(orgId, sandboxId)
            .getConfiguredCapacityPerSec();
    }

    /** Check and lift throttles where conditions have cleared. */
    private static void updateThrottleLifts(Dataset<Row> batchDF,
                                             ClusterCapacityConfig clusterCap) {
        List<Row> sandboxCombos = batchDF
            .select("org_id", "sandbox_id")
            .distinct()
            .collectAsList();

        for (Row combo : sandboxCombos) {
            String orgId     = combo.getString(0);
            String sandboxId = combo.getString(1);

            ThrottleState state = redisClient.readThrottleState(orgId, sandboxId);
            if (state == null || !state.isThrottled()) continue;

            boolean stillOverCapacity = readIsOverCapacity(orgId, sandboxId,
                orgId + ":" + sandboxId);
            long elapsedSeconds = Duration.between(
                state.getThrottleStartTime(), Instant.now()).getSeconds();

            boolean minDurationElapsed = elapsedSeconds >= clusterCap.getMinThrottleDurationSeconds();

            if (!stillOverCapacity && minDurationElapsed) {
                redisClient.liftThrottle(orgId, sandboxId, elapsedSeconds);
                metrics.sandboxThrottleActive
                    .labels(orgId, sandboxId, EnvironmentConfig.CLUSTER_ID).set(0);
                metrics.sandboxThrottleDurationSeconds
                    .labels(orgId, sandboxId, EnvironmentConfig.CLUSTER_ID).set(0);
                log.info("{\"event\":\"throttle_lifted\",\"org_id\":\"{}\",\"sandbox_id\":\"{}\"," +
                    "\"duration_seconds\":{}}", orgId, sandboxId, elapsedSeconds);
            }
        }
    }

    // ── Write to fan-in topic ─────────────────────────────────────────────────

    private static void writeToFaninTopic(Dataset<Row> permitted) {
        String faninTopic = configClient
            .getClusterMappingOrDefault(EnvironmentConfig.CLUSTER_ID)
            .getFaninTopic();

        if (faninTopic == null || faninTopic.isBlank()) {
            // Non-prod or fallback
            faninTopic = "fanin-nonprod";
        }

        permitted.select(
            lit(faninTopic).alias("topic"),
            to_json(struct(
                col("org_id"), col("sandbox_id"), col("sandbox_type"),
                col("is_production"), col("event_type"),
                col("event_timestamp"), col("payload")
            )).alias("value")
        ).write()
         .format("kafka")
         .option("kafka.bootstrap.servers", EnvironmentConfig.KAFKA_BOOTSTRAP_SERVERS)
         .save();
    }

    // ── Publish processed metrics ─────────────────────────────────────────────

    private static void publishProcessedMetrics(Dataset<Row> permitted) {
        permitted.groupBy("org_id", "sandbox_id", "event_type")
            .count()
            .foreach(row -> {
                metrics.permittedEventsTotal
                    .labels(row.getString(0), row.getString(1),
                            row.getString(2), EnvironmentConfig.CLUSTER_ID)
                    .inc(row.getLong(3));
            });
    }

    // ── Utility ───────────────────────────────────────────────────────────────

    private static Dataset<Row> unionAll(List<Dataset<Row>> parts, Dataset<Row> schema) {
        if (parts.isEmpty()) return schema.limit(0); // Empty DataFrame with correct schema
        Dataset<Row> result = parts.get(0);
        for (int i = 1; i < parts.size(); i++) {
            result = result.union(parts.get(i));
        }
        return result;
    }
}

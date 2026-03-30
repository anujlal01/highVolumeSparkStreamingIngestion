package com.platform.streaming.job1;

import com.platform.streaming.config.ConfigServiceClient;
import com.platform.streaming.config.EnvironmentConfig;
import com.platform.streaming.metrics.PlatformMetrics;
import com.platform.streaming.model.PlatformEvent;
import com.platform.streaming.model.SandboxCapacity;
import com.platform.streaming.redis.PlatformRedisClient;
import org.apache.spark.sql.*;
import org.apache.spark.sql.streaming.StreamingQuery;
import org.apache.spark.sql.streaming.Trigger;
import org.apache.spark.sql.types.DataTypes;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;

import static org.apache.spark.sql.functions.*;

/**
 * Spark Job 1 — Fan-Out and Observability
 *
 * Responsibilities:
 * 1. Read raw Kafka topic (JSON envelope)
 * 2. Drop malformed and disabled-sandbox events
 * 3. Count incoming events per org+sandbox+event_type → Redis + Prometheus
 * 4. Detect capacity breaches → Redis capacity state + Splunk FYI warning
 * 5. Fan-out production events to per-org Kafka topics
 * 6. Forward non-production events to shared fat topic
 *
 * Runs on: Databricks Runtime 17.3 LTS (Apache Spark 4.0.0)
 */
public class FanOutJob {

    private static final Logger log = LoggerFactory.getLogger(FanOutJob.class);

    private static ConfigServiceClient configClient;
    private static PlatformRedisClient redisClient;
    private static PlatformMetrics     metrics;
    private static SparkSession        spark;

    public static void main(String[] args) throws Exception {
        log.info("{\"event\":\"job1_starting\",\"cluster_id\":\"{}\"}", EnvironmentConfig.CLUSTER_ID);
        EnvironmentConfig.logStartupConfig();

        // ── Step 1: Initialize shared clients ─────────────────────────────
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
            "job1-fanout",
            EnvironmentConfig.CLUSTER_ID
        );

        // Signal startup health
        metrics.configServiceUnavailableAtStartup
            .labels("config-b", EnvironmentConfig.CLUSTER_ID)
            .set(configClient.isUsingCheckpointB() ? 1 : 0);
        metrics.redisAvailable
            .labels(EnvironmentConfig.CLUSTER_ID)
            .set(redisClient.isAvailable() ? 1 : 0);

        // ── Step 2: Build Spark session ────────────────────────────────────
        spark = SparkSession.builder()
            .appName("job1-fanout-" + EnvironmentConfig.CLUSTER_ID)
            .getOrCreate();
        spark.sparkContext().setLogLevel("WARN");

        // ── Step 3: Start streaming query ──────────────────────────────────
        startStreamingQuery();

        log.info("{\"event\":\"job1_started\"}");
    }

    private static void startStreamingQuery() throws Exception {
        String checkpointPath = EnvironmentConfig.CHECKPOINT_BASE_PATH
            + "/" + EnvironmentConfig.CLUSTER_ID + "/job1-fanout";

        // Read raw Kafka topic
        Dataset<Row> rawStream = spark.readStream()
            .format("kafka")
            .option("kafka.bootstrap.servers", EnvironmentConfig.KAFKA_BOOTSTRAP_SERVERS)
            .option("subscribe", EnvironmentConfig.RAW_KAFKA_TOPIC)
            .option("kafka.group.id", "platform-job1-fanout-" + EnvironmentConfig.CLUSTER_ID)
            .option("startingOffsets", "latest")
            .option("failOnDataLoss", "false")
            .option("kafka.session.timeout.ms", "30000")
            .option("kafka.request.timeout.ms", "40000")
            .load();

        // Parse JSON envelope
        Dataset<Row> events = rawStream
            .select(from_json(
                col("value").cast(DataTypes.StringType),
                PlatformEvent.SCHEMA
            ).alias("event"))
            .select("event.*");

        StreamingQuery query = events.writeStream()
            .trigger(Trigger.ProcessingTime(
                EnvironmentConfig.TRIGGER_INTERVAL_SECONDS + " seconds"))
            .option("checkpointLocation", checkpointPath)
            .foreachBatch((VoidFunction2<Dataset<Row>, Long>) FanOutJob::processBatch)
            .start();

        log.info("{\"event\":\"job1_streaming_query_started\"," +
            "\"checkpoint\":\"{}\",\"topic\":\"{}\"}", checkpointPath, EnvironmentConfig.RAW_KAFKA_TOPIC);

        query.awaitTermination();
    }

    // ── foreachBatch ──────────────────────────────────────────────────────────

    static void processBatch(Dataset<Row> batchDF, long batchId) {
        Instant batchStart = Instant.now();
        log.debug("{\"event\":\"job1_batch_start\",\"batch_id\":{}}", batchId);

        try {
            // Step 1 — Refresh config if 1 hour elapsed (non-blocking)
            configClient.refreshIfDue();

            // Step 2 — Cache config for this batch
            Map<String, SandboxCapacity> capacities = configClient.getAllSandboxCapacities();

            // Step 3 — Drop malformed events (missing required fields)
            Dataset<Row> valid = dropMalformed(batchDF);

            // Step 4 — Drop disabled sandbox events
            Dataset<Row> enabled = dropDisabled(valid, capacities);

            // Step 5 — Count incoming per org+sandbox+event_type
            //          ZONE 1 OBSERVABILITY — before any routing
            countAndPublishIncoming(enabled, capacities);

            // Step 6 — Split production vs non-production
            Dataset<Row> prodEvents    = enabled.filter(col("is_production").equalTo(true));
            Dataset<Row> nonProdEvents = enabled.filter(col("is_production").equalTo(false));

            // Step 7 — Fan-out production events to per-org Kafka topics
            if (!prodEvents.isEmpty()) {
                fanOutToOrgTopics(prodEvents);
            }

            // Step 8 — Forward non-production to shared fat topic
            if (!nonProdEvents.isEmpty()) {
                writeToNonProdTopic(nonProdEvents);
            }

        } catch (Exception e) {
            log.error("{\"event\":\"job1_batch_error\",\"batch_id\":{},\"error\":\"{}\"}",
                batchId, e.getMessage(), e);
        } finally {
            long durationMs = Duration.between(batchStart, Instant.now()).toMillis();
            metrics.fanoutBatchDurationMs
                .labels(EnvironmentConfig.CLUSTER_ID)
                .set(durationMs);
            metrics.redisAvailable
                .labels(EnvironmentConfig.CLUSTER_ID)
                .set(redisClient.isAvailable() ? 1 : 0);
            metrics.push();
        }
    }

    // ── Drop malformed events ─────────────────────────────────────────────────

    private static Dataset<Row> dropMalformed(Dataset<Row> batchDF) {
        Dataset<Row> valid = batchDF.filter(
            col("org_id").isNotNull()
                .and(col("sandbox_id").isNotNull())
                .and(col("event_type").isNotNull())
                .and(col("org_id").notEqual(""))
                .and(col("sandbox_id").notEqual(""))
        );

        long dropped = batchDF.count() - valid.count();
        if (dropped > 0) {
            metrics.malformedEventsDropped
                .labels(EnvironmentConfig.CLUSTER_ID)
                .inc(dropped);
            log.warn("{\"event\":\"malformed_events_dropped\",\"count\":{}}", dropped);
        }
        return valid;
    }

    // ── Drop disabled sandbox events ──────────────────────────────────────────

    private static Dataset<Row> dropDisabled(Dataset<Row> batchDF,
                                              Map<String, SandboxCapacity> capacities) {
        // Collect disabled sandbox keys
        List<String> disabledKeys = capacities.values().stream()
            .filter(sc -> !sc.isEnabled())
            .map(sc -> sc.getOrgId() + ":" + sc.getSandboxId())
            .toList();

        if (disabledKeys.isEmpty()) return batchDF;

        // Create composite key column and filter out disabled
        Dataset<Row> withKey = batchDF.withColumn("_sandbox_key",
            concat(col("org_id"), lit(":"), col("sandbox_id")));

        Dataset<Row> disabled = withKey.filter(col("_sandbox_key").isin(
            disabledKeys.toArray(new String[0])));

        // Count and alert per disabled sandbox
        disabled.groupBy("org_id", "sandbox_id")
            .count()
            .foreach(row -> {
                String orgId     = row.getString(0);
                String sandboxId = row.getString(1);
                long   count     = row.getLong(2);
                metrics.disabledSandboxEventsDropped
                    .labels(orgId, sandboxId, EnvironmentConfig.CLUSTER_ID)
                    .inc(count);
                log.warn("{\"event\":\"disabled_sandbox_events_dropped\"," +
                    "\"org_id\":\"{}\",\"sandbox_id\":\"{}\",\"count\":{}}", orgId, sandboxId, count);
            });

        return withKey.filter(col("_sandbox_key").isin(
            disabledKeys.toArray(new String[0])).not()).drop("_sandbox_key");
    }

    // ── Count incoming and write to Redis ─────────────────────────────────────

    private static void countAndPublishIncoming(Dataset<Row> events,
                                                  Map<String, SandboxCapacity> capacities) {
        int windowSecs = configClient.getRollingWindowSeconds();

        // Add timestamp column for windowing
        Dataset<Row> withTs = events.withColumn("event_ts",
            to_timestamp(col("event_timestamp").divide(1000)));

        // Compute rolling average using Spark sliding window
        Dataset<Row> rollingAvg = withTs
            .withWatermark("event_ts", windowSecs + " seconds")
            .groupBy(
                col("org_id"),
                col("sandbox_id"),
                functions.window(col("event_ts"), windowSecs + " seconds")
            )
            .agg(
                count("*").divide(windowSecs).alias("avg_per_sec"),
                count("*").alias("event_count")
            );

        // For each sandbox: push to Prometheus, write to Redis, check capacity breach
        rollingAvg.foreach(row -> {
            String orgId     = row.getString(0);
            String sandboxId = row.getString(1);
            double avgPerSec = row.getDouble(3);
            long   evtCount  = row.getLong(4);

            String key = orgId + ":" + sandboxId;
            SandboxCapacity cap = capacities.getOrDefault(
                key,
                configClient.getSandboxCapacityOrDefault(orgId, sandboxId)
            );
            boolean isOver = avgPerSec > cap.getConfiguredCapacityPerSec();

            // Push to Prometheus
            metrics.incomingAvgPerSec
                .labels(orgId, sandboxId, EnvironmentConfig.CLUSTER_ID)
                .set(avgPerSec);
            metrics.sandboxOverCapacity
                .labels(orgId, sandboxId, EnvironmentConfig.CLUSTER_ID)
                .set(isOver ? 1 : 0);

            // Write capacity state to Redis (read by Job 2 for throttle decisions)
            try {
                redisClient.writeCapacityState(
                    orgId, sandboxId, avgPerSec, isOver,
                    cap.getConfiguredCapacityPerSec(), windowSecs);
            } catch (Exception e) {
                metrics.redisWriteFailureTotal
                    .labels(EnvironmentConfig.CLUSTER_ID).inc();
                log.warn("{\"event\":\"redis_write_failed\",\"org_id\":\"{}\",\"sandbox_id\":\"{}\"," +
                    "\"error\":\"{}\"}", orgId, sandboxId, e.getMessage());
            }

            // FYI capacity breach warning to Splunk
            if (isOver) {
                log.warn("{\"event\":\"capacity_breach\",\"org_id\":\"{}\",\"sandbox_id\":\"{}\"," +
                    "\"avg_per_sec\":{},\"configured_capacity\":{}," +
                    "\"cluster_id\":\"{}\"}",
                    orgId, sandboxId, avgPerSec,
                    cap.getConfiguredCapacityPerSec(), EnvironmentConfig.CLUSTER_ID);
            }
        });

        // Also count raw events per event_type for Prometheus
        events.groupBy("org_id", "sandbox_id", "event_type")
            .count()
            .foreach(row -> {
                metrics.incomingEventsTotal
                    .labels(row.getString(0), row.getString(1),
                            row.getString(2), EnvironmentConfig.CLUSTER_ID)
                    .inc(row.getLong(3));
            });
    }

    // ── Fan-out production events to per-org Kafka topics ─────────────────────

    private static void fanOutToOrgTopics(Dataset<Row> prodEvents) {
        // Add target topic column derived from Config Service A
        // topic column drives native Spark Kafka per-org routing
        Dataset<Row> withTopic = prodEvents.withColumn("topic",
            callUDF("resolve_org_topic", col("org_id")));

        // Register UDF to resolve topic name per org
        spark.udf().register("resolve_org_topic",
            (String orgId) -> configClient.getClusterMappingOrDefault(orgId).getOrgKafkaTopic(),
            DataTypes.StringType);

        // Re-serialize to JSON and write to Kafka
        // The 'topic' column tells Spark which topic each row goes to
        withTopic.select(
            col("topic"),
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

    // ── Forward non-production events to shared fat topic ─────────────────────

    private static void writeToNonProdTopic(Dataset<Row> nonProdEvents) {
        nonProdEvents.select(
            lit(EnvironmentConfig.NON_PROD_FANOUT_TOPIC).alias("topic"),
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
}

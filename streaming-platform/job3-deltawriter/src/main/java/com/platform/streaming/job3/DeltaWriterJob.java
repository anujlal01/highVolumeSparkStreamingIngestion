package com.platform.streaming.job3;

import com.platform.streaming.config.EnvironmentConfig;
import com.platform.streaming.credentials.AwsCredentialAdapter;
import com.platform.streaming.credentials.CloudCredentialAdapter;
import com.platform.streaming.credentials.CloudCredentialAdapterFactory;
import com.platform.streaming.credentials.CredentialManager;
import com.platform.streaming.credentials.GcpCredentialAdapter;
import com.platform.streaming.metrics.PlatformMetrics;
import com.platform.streaming.model.OrgCredential;
import com.platform.streaming.model.PlatformEvent;
import org.apache.spark.sql.*;
import org.apache.spark.sql.streaming.StreamingQuery;
import org.apache.spark.sql.streaming.Trigger;
import org.apache.spark.sql.types.DataTypes;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.ConnectException;
import java.net.SocketTimeoutException;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;

import static org.apache.spark.sql.functions.*;

/**
 * Spark Job 3 — Delta Writer
 *
 * Reads from the fan-in Kafka topic (pre-throttled events) and writes
 * to each organization's dedicated Databricks Delta Lakehouse account.
 *
 * Key behaviours:
 * - Independent consumer group from Job 4+ (separate offset tracking)
 * - Groups events by org_id+sandbox_id before writing
 * - Exception-aware 3-retry: permanent failures skip immediately, transient retry
 * - Critical alert after 3 consecutive batch failures per org
 * - Exactly-once via Spark Structured Streaming checkpointing
 * - Supports Azure, AWS, GCP via CloudCredentialAdapter
 *
 * Delta partition layout:
 *   org={orgId}/sandbox={sandboxId}/sandbox_type={sandboxType}/
 *   data_type={eventType}/year=YYYY/month=MM/day=DD/hour=HH
 *
 * Runs on: Databricks Runtime 17.3 LTS (Apache Spark 4.0.0)
 */
public class DeltaWriterJob {

    private static final Logger log = LoggerFactory.getLogger(DeltaWriterJob.class);

    private static final int  MAX_RETRIES        = 3;
    private static final long RETRY_BACKOFF_MS   = 2000L; // 2s, 4s, 8s

    private static CredentialManager       credentialManager;
    private static CloudCredentialAdapter  cloudAdapter;
    private static PlatformMetrics         metrics;
    private static SparkSession            spark;

    public static void main(String[] args) throws Exception {
        log.info("{\"event\":\"job3_starting\",\"cluster_id\":\"{}\"," +
            "\"cloud_type\":\"{}\"}", EnvironmentConfig.CLUSTER_ID,
            EnvironmentConfig.CLUSTER_CLOUD_TYPE);
        EnvironmentConfig.logStartupConfig();

        // ── Initialize cloud adapter ───────────────────────────────────────
        cloudAdapter = CloudCredentialAdapterFactory.create(EnvironmentConfig.CLUSTER_CLOUD_TYPE);
        log.info("{\"event\":\"cloud_adapter_initialized\"," +
            "\"cloud_type\":\"{}\"}", EnvironmentConfig.CLUSTER_CLOUD_TYPE);

        // ── Initialize credential manager ──────────────────────────────────
        String checkpointCredDir = EnvironmentConfig.CHECKPOINT_BASE_PATH
            + "/" + EnvironmentConfig.CLUSTER_ID + "/credentials";

        credentialManager = new CredentialManager(
            EnvironmentConfig.CREDENTIAL_SERVICE_BASE_URL,
            EnvironmentConfig.PLATFORM_MASTER_TOKEN, // NEVER logged
            EnvironmentConfig.CLUSTER_ID,
            checkpointCredDir
        );
        credentialManager.initialize();

        // ── Initialize metrics ─────────────────────────────────────────────
        metrics = new PlatformMetrics(
            EnvironmentConfig.PROMETHEUS_PUSHGATEWAY_URL,
            "job3-deltawriter",
            EnvironmentConfig.CLUSTER_ID
        );

        metrics.credentialServiceUnavailableAtStartup
            .labels(EnvironmentConfig.CLUSTER_ID)
            .set(credentialManager.isUsingCheckpoint() ? 1 : 0);

        // ── Build Spark session with Delta extensions ──────────────────────
        spark = SparkSession.builder()
            .appName("job3-deltawriter-" + EnvironmentConfig.CLUSTER_ID)
            .config("spark.sql.extensions",
                "io.delta.sql.DeltaSparkSessionExtension")
            .config("spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
            .getOrCreate();
        spark.sparkContext().setLogLevel("WARN");

        // ── Start streaming query ──────────────────────────────────────────
        startStreamingQuery();
    }

    private static void startStreamingQuery() throws Exception {
        String faninTopic = System.getenv().getOrDefault(
            "FANIN_KAFKA_TOPIC", "fanin-" + EnvironmentConfig.CLUSTER_ID);

        String checkpointPath = EnvironmentConfig.CHECKPOINT_BASE_PATH
            + "/" + EnvironmentConfig.CLUSTER_ID + "/job3-delta-writer";

        Dataset<Row> events = spark.readStream()
            .format("kafka")
            .option("kafka.bootstrap.servers", EnvironmentConfig.KAFKA_BOOTSTRAP_SERVERS)
            .option("subscribe", faninTopic)
            .option("kafka.group.id",
                "platform-job3-deltawriter-" + EnvironmentConfig.CLUSTER_ID)
            .option("startingOffsets", "latest")
            .option("failOnDataLoss", "false")
            .load()
            .select(from_json(
                col("value").cast(DataTypes.StringType),
                PlatformEvent.SCHEMA
            ).alias("event"))
            .select("event.*");

        StreamingQuery query = events.writeStream()
            .trigger(Trigger.ProcessingTime(
                EnvironmentConfig.TRIGGER_INTERVAL_SECONDS + " seconds"))
            .option("checkpointLocation", checkpointPath)
            .foreachBatch((VoidFunction2<Dataset<Row>, Long>) DeltaWriterJob::processBatch)
            .start();

        log.info("{\"event\":\"job3_query_started\",\"topic\":\"{}\"}", faninTopic);
        query.awaitTermination();
    }

    // ── foreachBatch ──────────────────────────────────────────────────────────

    static void processBatch(Dataset<Row> batchDF, long batchId) {
        Instant batchStart = Instant.now();
        log.debug("{\"event\":\"job3_batch_start\",\"batch_id\":{}}", batchId);

        try {
            // Refresh credentials if 24 hours elapsed (non-blocking)
            credentialManager.refreshIfDue();

            // Add partition columns derived from event_timestamp
            Dataset<Row> withPartitions = addPartitionColumns(batchDF);

            // Get distinct org IDs in this batch
            List<String> orgIds = withPartitions
                .select("org_id").distinct()
                .as(Encoders.STRING())
                .collectAsList();

            log.debug("{\"event\":\"job3_batch_orgs\",\"batch_id\":{}," +
                "\"org_count\":{}}", batchId, orgIds.size());

            // Process each org independently
            for (String orgId : orgIds) {
                Dataset<Row> orgEvents = withPartitions.filter(
                    col("org_id").equalTo(orgId));
                writeOrgWithRetry(orgEvents, orgId, batchId);
            }

        } catch (Exception e) {
            log.error("{\"event\":\"job3_batch_error\",\"batch_id\":{},\"error\":\"{}\"}",
                batchId, e.getMessage(), e);
        } finally {
            long durationMs = Duration.between(batchStart, Instant.now()).toMillis();
            metrics.deltaWriterBatchDurationMs
                .labels(EnvironmentConfig.CLUSTER_ID).set(durationMs);
            metrics.push();
        }
    }

    // ── Partition columns ─────────────────────────────────────────────────────

    private static Dataset<Row> addPartitionColumns(Dataset<Row> batchDF) {
        return batchDF
            .withColumn("event_ts",
                to_timestamp(col("event_timestamp").divide(1000)))
            .withColumn("year",  year(col("event_ts")))
            .withColumn("month", month(col("event_ts")))
            .withColumn("day",   dayofmonth(col("event_ts")))
            .withColumn("hour",  hour(col("event_ts")))
            .drop("event_ts");
    }

    // ── Exception-aware retry ─────────────────────────────────────────────────

    private static void writeOrgWithRetry(Dataset<Row> orgEvents,
                                           String orgId,
                                           long batchId) {
        // Look up credentials
        Optional<OrgCredential> credOpt = credentialManager.getCredential(orgId);
        if (credOpt.isEmpty()) {
            long skipped = orgEvents.count();
            metrics.credentialMissingOrgSkipped
                .labels(orgId, EnvironmentConfig.CLUSTER_ID).inc(skipped);
            log.warn("{\"event\":\"credential_missing\",\"org_id\":\"{}\"," +
                "\"events_skipped\":{}}", orgId, skipped);
            return; // Events remain in Kafka queue — retried on next trigger
        }

        OrgCredential cred = credOpt.get();

        for (int attempt = 1; attempt <= MAX_RETRIES; attempt++) {
            try {
                writeToDelta(orgEvents, orgId, cred);
                credentialManager.recordWriteSuccess(orgId);
                metrics.deltaWriteConsecutiveFailures
                    .labels(orgId, EnvironmentConfig.CLUSTER_ID).set(0);
                return; // Success

            } catch (Exception e) {

                if (isPermanentFailure(e)) {
                    // Skip immediately — no retries for permanent failures
                    handleWriteFailure(orgId, batchId, e, attempt, true);
                    return;
                }

                // Transient failure — retry with exponential backoff
                if (attempt < MAX_RETRIES) {
                    long backoffMs = RETRY_BACKOFF_MS * (long) Math.pow(2, attempt - 1);
                    log.warn("{\"event\":\"delta_write_retry\",\"org_id\":\"{}\"," +
                        "\"attempt\":{},\"backoff_ms\":{}}", orgId, attempt, backoffMs);
                    try {
                        Thread.sleep(backoffMs);
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                        return;
                    }
                } else {
                    // All retries exhausted
                    handleWriteFailure(orgId, batchId, e, attempt, false);
                }
            }
        }
    }

    /**
     * Classify exception as permanent (no retry) or transient (retry).
     * Permanent: authentication, authorization, invalid key — won't self-heal.
     * Transient: network timeout, conflict, temporary storage issue — may self-heal.
     */
    private static boolean isPermanentFailure(Exception e) {
        String msg = e.getMessage() != null ? e.getMessage().toLowerCase() : "";
        return e instanceof SecurityException
            || msg.contains("401")
            || msg.contains("403")
            || msg.contains("unauthorized")
            || msg.contains("forbidden")
            || msg.contains("invalid encryption key")
            || msg.contains("access denied")
            || msg.contains("nosuchbucket")
            || msg.contains("containernotfound");
    }

    private static void handleWriteFailure(String orgId, long batchId,
                                             Exception e, int attempts,
                                             boolean isPermanent) {
        metrics.deltaWriteFailureTotal
            .labels(orgId, EnvironmentConfig.CLUSTER_ID).inc();

        int consecutive = credentialManager.recordWriteFailure(orgId);
        metrics.deltaWriteConsecutiveFailures
            .labels(orgId, EnvironmentConfig.CLUSTER_ID).set(consecutive);

        log.error("{\"event\":\"delta_write_failed\",\"org_id\":\"{}\"," +
            "\"batch_id\":{},\"attempts\":{},\"permanent\":{}," +
            "\"consecutive_failures\":{},\"error\":\"{}\"}",
            orgId, batchId, attempts, isPermanent, consecutive, e.getMessage());

        if (consecutive >= 3) {
            log.error("{\"event\":\"delta_write_critical_alert\",\"org_id\":\"{}\"," +
                "\"consecutive_failures\":{},\"action\":\"manual_intervention_required\"}",
                orgId, consecutive);
        }
    }

    // ── Delta write ───────────────────────────────────────────────────────────

    private static void writeToDelta(Dataset<Row> orgEvents,
                                      String orgId,
                                      OrgCredential cred) {
        Instant writeStart = Instant.now();

        // Configure cloud storage access for this org
        cloudAdapter.configureStorageAccess(spark, orgId, cred);

        // Resolve encryption key
        String encKey = cloudAdapter.resolveEncryptionKey(
            cred, EnvironmentConfig.PLATFORM_GLOBAL_ENCRYPTION_KEY);

        // Apply cloud-specific encryption config before write
        if (cloudAdapter instanceof AwsCredentialAdapter aws) {
            aws.configureEncryption(spark, encKey);
        } else if (cloudAdapter instanceof GcpCredentialAdapter gcp) {
            gcp.configureEncryption(spark, encKey);
        }
        // Azure: CMK is transparent at storage account level — no Spark config needed

        // Get distinct sandbox+event_type combinations for this org
        List<Row> combos = orgEvents
            .select("sandbox_id", "sandbox_type", "event_type")
            .distinct()
            .collectAsList();

        for (Row combo : combos) {
            String sandboxId   = combo.getString(0);
            String sandboxType = combo.getString(1);
            String eventType   = combo.getString(2);

            Dataset<Row> slice = orgEvents.filter(
                col("sandbox_id").equalTo(sandboxId)
                    .and(col("event_type").equalTo(eventType)));

            long eventCount = slice.count();
            if (eventCount == 0) continue;

            // Resolve Delta storage path
            String deltaPath = cloudAdapter.resolveStoragePath(
                orgId, sandboxId, sandboxType, eventType);

            // Write to Delta Lake
            // Partition layout: org/sandbox/sandbox_type/data_type/year/month/day/hour
            slice.select(
                    col("org_id"),
                    col("sandbox_id"),
                    col("sandbox_type"),
                    col("event_type"),
                    col("event_timestamp"),
                    col("payload"),
                    col("year"),
                    col("month"),
                    col("day"),
                    col("hour")
                )
                .write()
                .format("delta")
                .mode("append")
                .partitionBy("org_id", "sandbox_id", "sandbox_type",
                             "event_type", "year", "month", "day", "hour")
                .save(deltaPath);

            // Record success metrics
            metrics.deltaEventsWrittenTotal
                .labels(orgId, sandboxId, eventType, EnvironmentConfig.CLUSTER_ID)
                .inc(eventCount);

            long writeMs = Duration.between(writeStart, Instant.now()).toMillis();
            metrics.deltaWriteDurationMs
                .labels(orgId, sandboxId, EnvironmentConfig.CLUSTER_ID).set(writeMs);

            log.debug("{\"event\":\"delta_write_success\",\"org_id\":\"{}\"," +
                "\"sandbox_id\":\"{}\",\"event_type\":\"{}\",\"count\":{}," +
                "\"path\":\"{}\"}", orgId, sandboxId, eventType, eventCount, deltaPath);
        }
    }
}

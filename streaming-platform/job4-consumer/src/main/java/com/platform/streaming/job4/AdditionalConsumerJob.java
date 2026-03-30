package com.platform.streaming.job4;

import com.platform.streaming.config.EnvironmentConfig;
import com.platform.streaming.metrics.PlatformMetrics;
import com.platform.streaming.model.PlatformEvent;
import org.apache.spark.sql.*;
import org.apache.spark.sql.streaming.StreamingQuery;
import org.apache.spark.sql.streaming.Trigger;
import org.apache.spark.sql.types.DataTypes;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.ServiceLoader;

import static org.apache.spark.sql.functions.*;

/**
 * Spark Job 4 — Additional Consumer Pattern
 *
 * Template for any additional independent consumer group reading from the fan-in topic.
 * Examples: segmentation engine, data quality checker, real-time alerting, CDC publisher.
 *
 * Key design points:
 * - Independent Kafka consumer group (separate offset tracking from Job 3)
 * - Own checkpoint directory (completely independent of Job 3)
 * - No throttle logic — reads pre-throttled data from fan-in topic
 * - Pluggable processing via ConsumerEngine interface (SPI / ServiceLoader)
 * - Writes results to dedicated Delta Lake location
 *
 * To implement a custom consumer engine:
 * 1. Implement ConsumerEngine interface
 * 2. Register in META-INF/services/com.platform.streaming.job4.ConsumerEngine
 * 3. Deploy as a JAR alongside job4-consumer
 *
 * Runs on: Databricks Runtime 17.3 LTS (Apache Spark 4.0.0)
 */
public class AdditionalConsumerJob {

    private static final Logger log = LoggerFactory.getLogger(AdditionalConsumerJob.class);

    private static PlatformMetrics metrics;
    private static ConsumerEngine  engine;
    private static SparkSession    spark;

    public static void main(String[] args) throws Exception {
        String consumerPurpose = System.getenv().getOrDefault(
            "CONSUMER_PURPOSE", "additional-consumer");

        log.info("{\"event\":\"job4_starting\",\"cluster_id\":\"{}\"," +
            "\"purpose\":\"{}\"}", EnvironmentConfig.CLUSTER_ID, consumerPurpose);
        EnvironmentConfig.logStartupConfig();

        // ── Load pluggable consumer engine via ServiceLoader ───────────────
        ServiceLoader<ConsumerEngine> loader = ServiceLoader.load(ConsumerEngine.class);
        engine = loader.findFirst().orElse(new DefaultPassThroughEngine());
        log.info("{\"event\":\"consumer_engine_loaded\",\"engine\":\"{}\"}",
            engine.getClass().getSimpleName());

        // ── Initialize metrics ─────────────────────────────────────────────
        metrics = new PlatformMetrics(
            EnvironmentConfig.PROMETHEUS_PUSHGATEWAY_URL,
            "job4-" + consumerPurpose,
            EnvironmentConfig.CLUSTER_ID
        );

        // ── Build Spark session ────────────────────────────────────────────
        spark = SparkSession.builder()
            .appName("job4-" + consumerPurpose + "-" + EnvironmentConfig.CLUSTER_ID)
            .config("spark.sql.extensions",
                "io.delta.sql.DeltaSparkSessionExtension")
            .config("spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
            .getOrCreate();
        spark.sparkContext().setLogLevel("WARN");

        // ── Initialize consumer engine ─────────────────────────────────────
        engine.initialize(spark);

        startStreamingQuery(consumerPurpose);
    }

    private static void startStreamingQuery(String consumerPurpose) throws Exception {
        String faninTopic = System.getenv().getOrDefault(
            "FANIN_KAFKA_TOPIC", "fanin-" + EnvironmentConfig.CLUSTER_ID);

        // Consumer group name must be unique — different from Job 3
        String consumerGroup = "platform-job4-" + consumerPurpose
            + "-" + EnvironmentConfig.CLUSTER_ID;

        String checkpointPath = EnvironmentConfig.CHECKPOINT_BASE_PATH
            + "/" + EnvironmentConfig.CLUSTER_ID
            + "/job4-" + consumerPurpose;

        Dataset<Row> events = spark.readStream()
            .format("kafka")
            .option("kafka.bootstrap.servers", EnvironmentConfig.KAFKA_BOOTSTRAP_SERVERS)
            .option("subscribe", faninTopic)
            .option("kafka.group.id", consumerGroup)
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
            .foreachBatch((VoidFunction2<Dataset<Row>, Long>) AdditionalConsumerJob::processBatch)
            .start();

        log.info("{\"event\":\"job4_query_started\",\"topic\":\"{}\"," +
            "\"consumer_group\":\"{}\"}", faninTopic, consumerGroup);

        query.awaitTermination();
    }

    // ── foreachBatch ──────────────────────────────────────────────────────────

    static void processBatch(Dataset<Row> batchDF, long batchId) {
        Instant batchStart = Instant.now();

        try {
            // Add partition columns
            Dataset<Row> withPartitions = batchDF
                .withColumn("event_ts",
                    to_timestamp(col("event_timestamp").divide(1000)))
                .withColumn("year",  year(col("event_ts")))
                .withColumn("month", month(col("event_ts")))
                .withColumn("day",   dayofmonth(col("event_ts")))
                .withColumn("hour",  hour(col("event_ts")))
                .drop("event_ts");

            // Delegate processing to the pluggable engine
            Dataset<Row> results = engine.process(withPartitions, batchId);

            // Write results to Delta Lake
            if (results != null && !results.isEmpty()) {
                engine.writeResults(results, batchId);

                // Publish metrics
                results.groupBy("org_id", "sandbox_id")
                    .count()
                    .foreach(row -> {
                        metrics.permittedEventsTotal
                            .labels(row.getString(0), row.getString(1),
                                    "processed", EnvironmentConfig.CLUSTER_ID)
                            .inc(row.getLong(2));
                    });
            }

        } catch (Exception e) {
            log.error("{\"event\":\"job4_batch_error\",\"batch_id\":{},\"error\":\"{}\"}",
                batchId, e.getMessage(), e);
        } finally {
            long durationMs = Duration.between(batchStart, Instant.now()).toMillis();
            metrics.deltaWriterBatchDurationMs
                .labels(EnvironmentConfig.CLUSTER_ID).set(durationMs);
            metrics.push();
        }
    }
}

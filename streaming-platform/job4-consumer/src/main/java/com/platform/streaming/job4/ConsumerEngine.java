package com.platform.streaming.job4;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Pluggable consumer engine interface for Job 4.
 *
 * Implement this interface to add custom processing logic
 * (segmentation, data quality, alerting, CDC, etc.).
 *
 * Register implementation via SPI:
 *   META-INF/services/com.platform.streaming.job4.ConsumerEngine
 *
 * Contract:
 * - Input schema: PlatformEvent fields + year, month, day, hour partition columns
 * - Output: processed/enriched Dataset written to Delta Lake
 * - process() must be deterministic — may be called multiple times for same batch
 *   on Spark retry
 */
public interface ConsumerEngine {

    /**
     * Called once at job startup. Initialize any resources needed for processing.
     *
     * @param spark The active SparkSession
     */
    void initialize(SparkSession spark);

    /**
     * Process a micro-batch of platform events.
     *
     * @param batchDF  DataFrame with platform event fields + partition columns
     * @param batchId  Unique batch ID (monotonically increasing)
     * @return Processed/enriched DataFrame to be written by writeResults()
     */
    Dataset<Row> process(Dataset<Row> batchDF, long batchId);

    /**
     * Write processed results to Delta Lake or other sink.
     * Called after process() if results are non-null and non-empty.
     *
     * @param results  Processed DataFrame from process()
     * @param batchId  Batch ID for idempotency tracking
     */
    void writeResults(Dataset<Row> results, long batchId);
}

/**
 * Default no-op engine used when no ConsumerEngine implementation is registered.
 * Logs event counts and passes through without writing.
 * Replace with a real implementation via ServiceLoader.
 */
class DefaultPassThroughEngine implements ConsumerEngine {

    private static final Logger log = LoggerFactory.getLogger(DefaultPassThroughEngine.class);

    private SparkSession spark;

    @Override
    public void initialize(SparkSession spark) {
        this.spark = spark;
        log.warn("{\"event\":\"default_engine_active\"," +
            "\"message\":\"No ConsumerEngine implementation found. " +
            "Register one via META-INF/services/com.platform.streaming.job4.ConsumerEngine\"}");
    }

    @Override
    public Dataset<Row> process(Dataset<Row> batchDF, long batchId) {
        long count = batchDF.count();
        log.info("{\"event\":\"default_engine_passthrough\"," +
            "\"batch_id\":{},\"event_count\":{}}", batchId, count);
        return null; // Return null to skip writeResults()
    }

    @Override
    public void writeResults(Dataset<Row> results, long batchId) {
        // No-op — default engine does not write
    }
}

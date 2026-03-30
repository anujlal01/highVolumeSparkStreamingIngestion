package com.platform.streaming.metrics;

import io.prometheus.client.*;
import io.prometheus.client.exporter.PushGateway;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;

/**
 * Centralized Prometheus metrics client.
 * All metric names and labels are defined here.
 * Push to Pushgateway at the end of each foreachBatch.
 */
public class PlatformMetrics {

    private static final Logger log = LoggerFactory.getLogger(PlatformMetrics.class);

    private final PushGateway pushGateway;
    private final String      jobName;
    private final String      clusterId;
    private final CollectorRegistry registry;

    // ── Job 1 metrics ─────────────────────────────────────────────────────────
    public final Counter incomingEventsTotal;
    public final Gauge   incomingAvgPerSec;
    public final Gauge   sandboxOverCapacity;
    public final Counter malformedEventsDropped;
    public final Counter disabledSandboxEventsDropped;
    public final Counter redisWriteFailureTotal;
    public final Gauge   fanoutBatchDurationMs;

    // ── Job 2 metrics ─────────────────────────────────────────────────────────
    public final Gauge   clusterUtilizationPct;
    public final Gauge   clusterThroughputEventsPerSec;
    public final Gauge   sandboxThrottleActive;
    public final Counter permittedEventsTotal;
    public final Counter throttledEventsTotal;
    public final Counter redisReadFailureTotal;
    public final Gauge   faninBatchDurationMs;
    public final Gauge   sandboxThrottleDurationSeconds;

    // ── Job 3 metrics ─────────────────────────────────────────────────────────
    public final Counter deltaEventsWrittenTotal;
    public final Counter deltaWriteFailureTotal;
    public final Gauge   deltaWriteConsecutiveFailures;
    public final Counter credentialMissingOrgSkipped;
    public final Gauge   deltaWriteDurationMs;
    public final Gauge   deltaWriterBatchDurationMs;

    // ── Config client metrics ─────────────────────────────────────────────────
    public final Counter configRefreshSuccessTotal;
    public final Counter configRefreshFailureTotal;
    public final Gauge   configCacheAgeSeconds;
    public final Gauge   configServiceUnavailableAtStartup;
    public final Counter configCacheMissDefaultApplied;

    // ── Credential client metrics ─────────────────────────────────────────────
    public final Counter credentialRefreshSuccessTotal;
    public final Counter credentialRefreshFailureTotal;
    public final Gauge   credentialCacheAgeSeconds;
    public final Gauge   credentialServiceUnavailableAtStartup;

    // ── Redis metrics ─────────────────────────────────────────────────────────
    public final Gauge   redisAvailable;

    public PlatformMetrics(String pushGatewayUrl, String jobName, String clusterId) {
        this.jobName    = jobName;
        this.clusterId  = clusterId;
        this.registry   = new CollectorRegistry();

        try {
            this.pushGateway = new PushGateway(pushGatewayUrl);
        } catch (Exception e) {
            throw new IllegalStateException("Cannot connect to Prometheus Pushgateway: " + pushGatewayUrl, e);
        }

        // ── Job 1 ──────────────────────────────────────────────────────────
        incomingEventsTotal = Counter.build()
            .name("incoming_events_total")
            .help("Total incoming events per sandbox per event type")
            .labelNames("org_id", "sandbox_id", "event_type", "cluster_id")
            .register(registry);

        incomingAvgPerSec = Gauge.build()
            .name("incoming_avg_per_sec")
            .help("Rolling average events/sec per sandbox — Zone 1 observability")
            .labelNames("org_id", "sandbox_id", "cluster_id")
            .register(registry);

        sandboxOverCapacity = Gauge.build()
            .name("sandbox_over_capacity")
            .help("1 if sandbox rolling average exceeds configured capacity. FYI only.")
            .labelNames("org_id", "sandbox_id", "cluster_id")
            .register(registry);

        malformedEventsDropped = Counter.build()
            .name("malformed_events_dropped_total")
            .help("Events dropped due to missing or invalid envelope fields")
            .labelNames("cluster_id")
            .register(registry);

        disabledSandboxEventsDropped = Counter.build()
            .name("disabled_sandbox_events_dropped_total")
            .help("Events dropped because sandbox is_enabled = false")
            .labelNames("org_id", "sandbox_id", "cluster_id")
            .register(registry);

        redisWriteFailureTotal = Counter.build()
            .name("redis_write_failure_total")
            .help("Redis write failures — pipeline continues")
            .labelNames("cluster_id")
            .register(registry);

        fanoutBatchDurationMs = Gauge.build()
            .name("fanout_batch_duration_ms")
            .help("Job 1 foreachBatch processing time in milliseconds")
            .labelNames("cluster_id")
            .register(registry);

        // ── Job 2 ──────────────────────────────────────────────────────────
        clusterUtilizationPct = Gauge.build()
            .name("cluster_utilization_pct")
            .help("Current cluster throughput as % of max — primary throttle trigger")
            .labelNames("cluster_id")
            .register(registry);

        clusterThroughputEventsPerSec = Gauge.build()
            .name("cluster_throughput_events_per_sec")
            .help("Current events/sec being processed by this cluster")
            .labelNames("cluster_id")
            .register(registry);

        sandboxThrottleActive = Gauge.build()
            .name("sandbox_throttle_active")
            .help("1 if sandbox is currently throttled. Drives Grafana severe alert.")
            .labelNames("org_id", "sandbox_id", "cluster_id")
            .register(registry);

        permittedEventsTotal = Counter.build()
            .name("permitted_events_total")
            .help("Events written to fan-in topic per sandbox — Zone 7 processed rate")
            .labelNames("org_id", "sandbox_id", "event_type", "cluster_id")
            .register(registry);

        throttledEventsTotal = Counter.build()
            .name("throttled_events_total")
            .help("Events held back by throttle — excess stay in Kafka queue")
            .labelNames("org_id", "sandbox_id", "cluster_id")
            .register(registry);

        redisReadFailureTotal = Counter.build()
            .name("redis_read_failure_total")
            .help("Redis read failures — in-memory fallback used")
            .labelNames("cluster_id")
            .register(registry);

        faninBatchDurationMs = Gauge.build()
            .name("fanin_batch_duration_ms")
            .help("Job 2 foreachBatch processing time in milliseconds")
            .labelNames("cluster_id")
            .register(registry);

        sandboxThrottleDurationSeconds = Gauge.build()
            .name("sandbox_throttle_duration_seconds")
            .help("Seconds since throttle was activated for this sandbox")
            .labelNames("org_id", "sandbox_id", "cluster_id")
            .register(registry);

        // ── Job 3 ──────────────────────────────────────────────────────────
        deltaEventsWrittenTotal = Counter.build()
            .name("delta_events_written_total")
            .help("Events successfully written to Delta Lake per sandbox")
            .labelNames("org_id", "sandbox_id", "event_type", "cluster_id")
            .register(registry);

        deltaWriteFailureTotal = Counter.build()
            .name("delta_write_failure_total")
            .help("Delta write failures after all retries exhausted")
            .labelNames("org_id", "cluster_id")
            .register(registry);

        deltaWriteConsecutiveFailures = Gauge.build()
            .name("delta_write_consecutive_failures")
            .help("Consecutive batch failures for this org. Alert when >= 3.")
            .labelNames("org_id", "cluster_id")
            .register(registry);

        credentialMissingOrgSkipped = Counter.build()
            .name("credential_missing_org_skipped_total")
            .help("Events skipped because org has no credentials in cache")
            .labelNames("org_id", "cluster_id")
            .register(registry);

        deltaWriteDurationMs = Gauge.build()
            .name("delta_write_duration_ms")
            .help("Delta write time per org+sandbox in milliseconds")
            .labelNames("org_id", "sandbox_id", "cluster_id")
            .register(registry);

        deltaWriterBatchDurationMs = Gauge.build()
            .name("delta_writer_batch_duration_ms")
            .help("Job 3 total foreachBatch processing time in milliseconds")
            .labelNames("cluster_id")
            .register(registry);

        // ── Config client ──────────────────────────────────────────────────
        configRefreshSuccessTotal = Counter.build()
            .name("config_refresh_success_total")
            .help("Successful config service refreshes")
            .labelNames("service", "cluster_id")
            .register(registry);

        configRefreshFailureTotal = Counter.build()
            .name("config_refresh_failure_total")
            .help("Failed config service refresh attempts")
            .labelNames("service", "error_code", "cluster_id")
            .register(registry);

        configCacheAgeSeconds = Gauge.build()
            .name("config_cache_age_seconds")
            .help("Seconds since last successful config refresh. Alert when > 2 hours.")
            .labelNames("service", "cluster_id")
            .register(registry);

        configServiceUnavailableAtStartup = Gauge.build()
            .name("config_service_unavailable_at_startup")
            .help("1 if job started using checkpoint config")
            .labelNames("service", "cluster_id")
            .register(registry);

        configCacheMissDefaultApplied = Counter.build()
            .name("config_cache_miss_default_applied_total")
            .help("Cache miss at runtime — default capacity applied")
            .labelNames("org_id", "sandbox_id", "cluster_id")
            .register(registry);

        // ── Credential client ──────────────────────────────────────────────
        credentialRefreshSuccessTotal = Counter.build()
            .name("credential_refresh_success_total")
            .help("Successful credential service refreshes")
            .labelNames("cluster_id")
            .register(registry);

        credentialRefreshFailureTotal = Counter.build()
            .name("credential_refresh_failure_total")
            .help("Failed credential service refresh attempts")
            .labelNames("error_code", "cluster_id")
            .register(registry);

        credentialCacheAgeSeconds = Gauge.build()
            .name("credential_cache_age_seconds")
            .help("Seconds since last successful credential refresh")
            .labelNames("cluster_id")
            .register(registry);

        credentialServiceUnavailableAtStartup = Gauge.build()
            .name("credential_service_unavailable_at_startup")
            .help("1 if job started using checkpoint credentials")
            .labelNames("cluster_id")
            .register(registry);

        // ── Redis ──────────────────────────────────────────────────────────
        redisAvailable = Gauge.build()
            .name("redis_available")
            .help("1 if Redis is reachable. 0 if degraded mode.")
            .labelNames("cluster_id")
            .register(registry);
    }

    /**
     * Push all metrics to Prometheus Pushgateway.
     * Called at the end of each foreachBatch.
     * Non-blocking on failure — logs warning and continues.
     */
    public void push() {
        try {
            Map<String, String> groupingKey = new HashMap<>();
            groupingKey.put("cluster_id", clusterId);
            pushGateway.push(registry, jobName, groupingKey);
        } catch (IOException e) {
            log.warn("{\"event\":\"prometheus_push_failed\",\"error\":\"{}\"}", e.getMessage());
        }
    }
}

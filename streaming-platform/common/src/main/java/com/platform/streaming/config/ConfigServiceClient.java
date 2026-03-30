package com.platform.streaming.config;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.platform.streaming.model.ClusterCapacityConfig;
import com.platform.streaming.model.ClusterMapping;
import com.platform.streaming.model.SandboxCapacity;
import org.apache.hc.client5.http.classic.methods.HttpGet;
import org.apache.hc.client5.http.impl.classic.CloseableHttpClient;
import org.apache.hc.client5.http.impl.classic.HttpClients;
import org.apache.hc.core5.http.io.entity.EntityUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.*;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

/**
 * Shared client for Config Service A (cluster mappings) and Config Service B (sandbox capacities).
 *
 * Design principles:
 * - Bulk fetch at startup, 1-hour incremental refresh using modified_since
 * - Never makes live API calls on the hot processing path (foreachBatch)
 * - Fail-open: falls back to checkpoint, then to defaults — job never fails to start
 * - Non-blocking background refresh — current batch uses existing cache
 * - getXxxOrDefault() methods always return a value, never null/throw
 */
public class ConfigServiceClient implements Closeable {

    private static final Logger log = LoggerFactory.getLogger(ConfigServiceClient.class);

    private static final long REFRESH_INTERVAL_MS       = 60 * 60 * 1000L; // 1 hour
    private static final int  MAX_RETRY_ATTEMPTS        = 3;
    private static final long RETRY_BACKOFF_BASE_MS     = 1000L;

    private final String serviceABaseUrl;
    private final String serviceBBaseUrl;
    private final String clusterId;
    private final long   defaultCapacityPerSec;
    private final String checkpointDir;

    private final ObjectMapper objectMapper;
    private final CloseableHttpClient httpClient;
    private final ExecutorService refreshExecutor;

    // ── In-memory caches ──────────────────────────────────────────────────────
    private final ConcurrentHashMap<String, ClusterMapping>    clusterMappings    = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, SandboxCapacity>   sandboxCapacities  = new ConcurrentHashMap<>();
    private final AtomicReference<ClusterMapping>              defaultCluster     = new AtomicReference<>();
    private final AtomicReference<ClusterCapacityConfig>       clusterCapacity    = new AtomicReference<>();

    // ── Refresh tracking ──────────────────────────────────────────────────────
    private volatile Instant lastRefreshA           = null;
    private volatile Instant lastRefreshB           = null;
    private volatile long    currentConfigVersionA  = -1;
    private volatile long    currentConfigVersionB  = -1;
    private volatile boolean usingCheckpointA       = false;
    private volatile boolean usingCheckpointB       = false;
    private volatile int     rollingWindowSeconds   = 60;

    public ConfigServiceClient(String serviceABaseUrl,
                               String serviceBBaseUrl,
                               String clusterId,
                               long defaultCapacityPerSec,
                               String checkpointDir) {
        this.serviceABaseUrl       = serviceABaseUrl;
        this.serviceBBaseUrl       = serviceBBaseUrl;
        this.clusterId             = clusterId;
        this.defaultCapacityPerSec = defaultCapacityPerSec;
        this.checkpointDir         = checkpointDir;

        this.objectMapper = new ObjectMapper()
            .registerModule(new JavaTimeModule());
        this.httpClient   = HttpClients.createDefault();
        this.refreshExecutor = Executors.newSingleThreadExecutor(r -> {
            Thread t = new Thread(r, "config-refresh-thread");
            t.setDaemon(true);
            return t;
        });
    }

    // ── Startup ───────────────────────────────────────────────────────────────

    /**
     * Called once at job startup. Loads full config from services.
     * Falls back to checkpoint, then defaults if service unavailable.
     */
    public void initialize() {
        log.info("{\"event\":\"config_client_init\",\"cluster_id\":\"{}\"}", clusterId);
        loadServiceA();
        loadServiceB();
    }

    private void loadServiceA() {
        if (serviceABaseUrl == null || serviceABaseUrl.isBlank()) {
            log.warn("{\"event\":\"config_service_a_url_missing\",\"action\":\"skip\"}");
            return;
        }
        try {
            String url  = serviceABaseUrl + "/api/v1/cluster-mappings";
            String body = fetchWithRetry(url);
            parseAndStoreServiceA(body);
            writeCheckpoint("config-a", body);
            usingCheckpointA = false;
            log.info("{\"event\":\"config_a_loaded\",\"version\":{},\"orgs\":{}}",
                currentConfigVersionA, clusterMappings.size());
        } catch (Exception e) {
            log.warn("{\"event\":\"config_a_load_failed\",\"error\":\"{}\"}", e.getMessage());
            tryLoadCheckpoint("config-a", this::parseAndStoreServiceA);
        }
    }

    private void loadServiceB() {
        try {
            String url = serviceBBaseUrl + "/api/v1/sandbox-capacities"
                + "?cluster_id=" + clusterId;
            String body = fetchWithRetry(url);
            parseAndStoreServiceB(body);
            writeCheckpoint("config-b", body);
            usingCheckpointB = false;

            // Load cluster capacity config
            String capUrl  = serviceBBaseUrl + "/api/v1/cluster-capacities"
                + "?cluster_id=" + clusterId;
            String capBody = fetchWithRetry(capUrl);
            parseAndStoreClusterCapacity(capBody);

            log.info("{\"event\":\"config_b_loaded\",\"version\":{},\"sandboxes\":{}}",
                currentConfigVersionB, sandboxCapacities.size());
        } catch (Exception e) {
            log.warn("{\"event\":\"config_b_load_failed\",\"error\":\"{}\"}", e.getMessage());
            tryLoadCheckpoint("config-b", this::parseAndStoreServiceB);
        }
    }

    // ── Periodic refresh (non-blocking) ──────────────────────────────────────

    /**
     * Called at the top of every foreachBatch.
     * Triggers a background refresh if 1 hour has elapsed since last refresh.
     * Current batch uses existing in-memory cache — never blocks.
     */
    public void refreshIfDue() {
        Instant now = Instant.now();
        boolean aDue = lastRefreshA == null ||
            now.toEpochMilli() - lastRefreshA.toEpochMilli() > REFRESH_INTERVAL_MS;
        boolean bDue = lastRefreshB == null ||
            now.toEpochMilli() - lastRefreshB.toEpochMilli() > REFRESH_INTERVAL_MS;

        if (aDue || bDue) {
            refreshExecutor.submit(() -> {
                if (aDue && !serviceABaseUrl.isBlank()) incrementalRefreshA();
                if (bDue) incrementalRefreshB();
            });
        }
    }

    private void incrementalRefreshA() {
        try {
            String sinceParam = lastRefreshA != null
                ? "?modified_since=" + lastRefreshA.toString() : "";
            String url  = serviceABaseUrl + "/api/v1/cluster-mappings" + sinceParam;
            String body = fetchWithRetry(url);
            long   prevVersion = currentConfigVersionA;
            parseAndStoreServiceA(body); // merges changes
            lastRefreshA = Instant.now();
            writeCheckpoint("config-a", body);
            if (currentConfigVersionA != prevVersion) {
                log.info("{\"event\":\"config_a_version_change\",\"prev\":{},\"current\":{}}",
                    prevVersion, currentConfigVersionA);
            }
        } catch (Exception e) {
            log.warn("{\"event\":\"config_a_refresh_failed\",\"error\":\"{}\"}", e.getMessage());
        }
    }

    private void incrementalRefreshB() {
        try {
            String sinceParam = lastRefreshB != null
                ? "&modified_since=" + lastRefreshB.toString() : "";
            String url  = serviceBBaseUrl + "/api/v1/sandbox-capacities"
                + "?cluster_id=" + clusterId + sinceParam;
            String body = fetchWithRetry(url);
            long   prevVersion = currentConfigVersionB;
            parseAndStoreServiceB(body);
            lastRefreshB = Instant.now();
            writeCheckpoint("config-b", body);
            if (currentConfigVersionB != prevVersion) {
                log.info("{\"event\":\"config_b_version_change\",\"prev\":{},\"current\":{}}",
                    prevVersion, currentConfigVersionB);
            }
        } catch (Exception e) {
            log.warn("{\"event\":\"config_b_refresh_failed\",\"error\":\"{}\"}", e.getMessage());
        }
    }

    // ── Cache accessors (hot path — always returns a value, never null) ───────

    /** Returns mapping for org, or default cluster if not found. Never null. */
    public ClusterMapping getClusterMappingOrDefault(String orgId) {
        ClusterMapping m = clusterMappings.get(orgId);
        if (m == null) {
            log.warn("{\"event\":\"cluster_mapping_cache_miss\",\"org_id\":\"{}\"," +
                "\"action\":\"using_default\"}", orgId);
            return defaultCluster.get();
        }
        return m;
    }

    /** Returns all cluster mappings. */
    public Map<String, ClusterMapping> getAllClusterMappings() {
        return Collections.unmodifiableMap(clusterMappings);
    }

    /** Returns topic list for orgs assigned to this cluster. */
    public String getOrgTopicsForCluster() {
        return clusterMappings.values().stream()
            .filter(m -> m.getClusterId().equals(clusterId))
            .map(ClusterMapping::getOrgKafkaTopic)
            .filter(Objects::nonNull)
            .distinct()
            .collect(Collectors.joining(","));
    }

    /** Returns capacity for sandbox, or default if not found. Never null. */
    public SandboxCapacity getSandboxCapacityOrDefault(String orgId, String sandboxId) {
        String key = orgId + ":" + sandboxId;
        SandboxCapacity cap = sandboxCapacities.get(key);
        if (cap == null) {
            log.warn("{\"event\":\"sandbox_capacity_cache_miss\"," +
                "\"org_id\":\"{}\",\"sandbox_id\":\"{}\"," +
                "\"default_capacity\":{}}", orgId, sandboxId, defaultCapacityPerSec);
            SandboxCapacity defaultCap = new SandboxCapacity();
            defaultCap.setOrgId(orgId);
            defaultCap.setSandboxId(sandboxId);
            defaultCap.setConfiguredCapacityPerSec(defaultCapacityPerSec);
            defaultCap.setEnabled(true);
            defaultCap.setProduction(true);
            return defaultCap;
        }
        return cap;
    }

    /** Returns all sandbox capacities. */
    public Map<String, SandboxCapacity> getAllSandboxCapacities() {
        return Collections.unmodifiableMap(sandboxCapacities);
    }

    /** Returns cluster capacity config. Never null — has safe defaults. */
    public ClusterCapacityConfig getClusterCapacityConfig() {
        ClusterCapacityConfig cfg = clusterCapacity.get();
        if (cfg == null) {
            // Safe defaults if config not loaded
            cfg = new ClusterCapacityConfig();
            cfg.setClusterId(clusterId);
            cfg.setMaxThroughputPerSec(1_000_000L);
            cfg.setThrottleThresholdPct(75);
            cfg.setThrottleLowerThresholdPct(60);
            cfg.setMinThrottleDurationSeconds(300);
        }
        return cfg;
    }

    public int getRollingWindowSeconds()    { return rollingWindowSeconds; }
    public boolean isUsingCheckpointA()     { return usingCheckpointA; }
    public boolean isUsingCheckpointB()     { return usingCheckpointB; }
    public long getCurrentConfigVersionA()  { return currentConfigVersionA; }
    public long getCurrentConfigVersionB()  { return currentConfigVersionB; }

    // ── JSON parsing ──────────────────────────────────────────────────────────

    private void parseAndStoreServiceA(String body) throws Exception {
        JsonNode root = objectMapper.readTree(body);
        if (root.has("config_version")) {
            currentConfigVersionA = root.get("config_version").asLong();
        }
        // Parse default cluster
        if (root.has("default_cluster")) {
            ClusterMapping def = new ClusterMapping();
            JsonNode dc = root.get("default_cluster");
            def.setClusterId(dc.get("cluster_id").asText());
            def.setFaninTopic(dc.get("fanin_topic").asText());
            def.setDefaultCluster(true);
            defaultCluster.set(def);
        }
        // Parse mappings — upsert by org_id
        JsonNode mappings = root.path("mappings");
        if (mappings.isArray()) {
            for (JsonNode node : mappings) {
                ClusterMapping m = objectMapper.treeToValue(node, ClusterMapping.class);
                clusterMappings.put(m.getOrgId(), m);
            }
        }
        lastRefreshA = Instant.now();
    }

    private void parseAndStoreServiceB(String body) throws Exception {
        JsonNode root = objectMapper.readTree(body);
        if (root.has("config_version")) {
            currentConfigVersionB = root.get("config_version").asLong();
        }
        if (root.has("rolling_window_seconds")) {
            rollingWindowSeconds = root.get("rolling_window_seconds").asInt(60);
        }
        JsonNode sandboxes = root.path("sandboxes");
        if (sandboxes.isArray()) {
            for (JsonNode node : sandboxes) {
                SandboxCapacity sc = objectMapper.treeToValue(node, SandboxCapacity.class);
                sandboxCapacities.put(sc.cacheKey(), sc);
            }
        }
        lastRefreshB = Instant.now();
    }

    private void parseAndStoreClusterCapacity(String body) throws Exception {
        JsonNode root     = objectMapper.readTree(body);
        JsonNode clusters = root.path("clusters");
        if (clusters.isArray()) {
            for (JsonNode node : clusters) {
                ClusterCapacityConfig cfg =
                    objectMapper.treeToValue(node, ClusterCapacityConfig.class);
                if (clusterId.equals(cfg.getClusterId())) {
                    clusterCapacity.set(cfg);
                    log.info("{\"event\":\"cluster_capacity_loaded\",\"config\":\"{}\"}",
                        cfg.toString());
                    break;
                }
            }
        }
    }

    // ── HTTP with retry ───────────────────────────────────────────────────────

    private String fetchWithRetry(String url) throws Exception {
        Exception lastException = null;
        for (int attempt = 1; attempt <= MAX_RETRY_ATTEMPTS; attempt++) {
            try {
                HttpGet request = new HttpGet(url);
                return httpClient.execute(request, response -> {
                    int statusCode = response.getCode();
                    String body    = EntityUtils.toString(response.getEntity());
                    if (statusCode == 200) return body;
                    if (statusCode == 401) throw new SecurityException(
                        "Unauthorized — check PLATFORM_MASTER_TOKEN. Status: 401");
                    if (statusCode == 404) return "{\"mappings\":[],\"sandboxes\":[]}";
                    throw new IOException("HTTP " + statusCode + " from " + url);
                });
            } catch (SecurityException e) {
                throw e; // Do not retry auth failures
            } catch (Exception e) {
                lastException = e;
                if (attempt < MAX_RETRY_ATTEMPTS) {
                    long backoffMs = RETRY_BACKOFF_BASE_MS * (long) Math.pow(2, attempt - 1);
                    log.warn("{\"event\":\"config_fetch_retry\",\"attempt\":{},\"url\":\"{}\"," +
                        "\"backoff_ms\":{}}", attempt, url, backoffMs);
                    Thread.sleep(backoffMs);
                }
            }
        }
        throw lastException;
    }

    // ── Checkpoint persistence ────────────────────────────────────────────────

    private void writeCheckpoint(String name, String body) {
        try {
            Files.createDirectories(Paths.get(checkpointDir));
            String path = checkpointDir + "/" + name + "-last-good.json";
            String wrapped = "{\"fetched_at\":\"" + Instant.now() + "\"," +
                "\"payload\":" + body + "}";
            Files.writeString(Paths.get(path), wrapped);
        } catch (Exception e) {
            log.warn("{\"event\":\"checkpoint_write_failed\",\"name\":\"{}\",\"error\":\"{}\"}",
                name, e.getMessage());
        }
    }

    private void tryLoadCheckpoint(String name, CheckedConsumer<String> parser) {
        String path = checkpointDir + "/" + name + "-last-good.json";
        try {
            String content = Files.readString(Paths.get(path));
            JsonNode root  = objectMapper.readTree(content);
            String payload = root.get("payload").toString();
            parser.accept(payload);
            if ("config-a".equals(name)) usingCheckpointA = true;
            if ("config-b".equals(name)) usingCheckpointB = true;
            log.warn("{\"event\":\"using_checkpoint_config\",\"name\":\"{}\"}", name);
        } catch (Exception e) {
            log.warn("{\"event\":\"checkpoint_load_failed\",\"name\":\"{}\",\"action\":" +
                "\"using_defaults\",\"error\":\"{}\"}", name, e.getMessage());
        }
    }

    @FunctionalInterface
    interface CheckedConsumer<T> {
        void accept(T t) throws Exception;
    }

    @Override
    public void close() {
        refreshExecutor.shutdownNow();
        try { httpClient.close(); } catch (IOException ignored) {}
    }
}

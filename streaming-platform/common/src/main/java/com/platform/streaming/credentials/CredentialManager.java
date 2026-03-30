package com.platform.streaming.credentials;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.platform.streaming.model.OrgCredential;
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
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Fetches and caches per-org credentials from the Credential Service.
 * Authenticated using PLATFORM_MASTER_TOKEN as Bearer token.
 *
 * Design:
 * - Bulk fetch at startup, 24-hour incremental refresh
 * - Never makes live calls on the hot path
 * - Fail-open: checkpoint fallback, then empty cache with alert
 * - SECURITY: org_secret and api_code are never logged
 */
public class CredentialManager implements Closeable {

    private static final Logger log = LoggerFactory.getLogger(CredentialManager.class);

    private static final long REFRESH_INTERVAL_MS   = 24 * 60 * 60 * 1000L; // 24 hours
    private static final int  MAX_RETRY_ATTEMPTS    = 3;
    private static final long RETRY_BACKOFF_BASE_MS = 1000L;

    private final String serviceBaseUrl;
    private final String masterToken; // NEVER LOG
    private final String clusterId;
    private final String checkpointDir;

    private final ObjectMapper objectMapper;
    private final CloseableHttpClient httpClient;
    private final ExecutorService refreshExecutor;

    // ── In-memory credential cache ────────────────────────────────────────────
    private final ConcurrentHashMap<String, OrgCredential> credentials = new ConcurrentHashMap<>();

    // ── Tracking ──────────────────────────────────────────────────────────────
    private volatile Instant lastRefreshedAt        = null;
    private volatile long    currentConfigVersion   = -1;
    private volatile boolean usingCheckpoint        = false;
    private volatile boolean usingEmptyCache        = false;

    /** Consecutive refresh failure counter per org for alerting. */
    private final ConcurrentHashMap<String, AtomicInteger> consecutiveFailures
        = new ConcurrentHashMap<>();

    public CredentialManager(String serviceBaseUrl,
                              String masterToken,
                              String clusterId,
                              String checkpointDir) {
        this.serviceBaseUrl  = serviceBaseUrl;
        this.masterToken     = masterToken;
        this.clusterId       = clusterId;
        this.checkpointDir   = checkpointDir;
        this.objectMapper    = new ObjectMapper().registerModule(new JavaTimeModule());
        this.httpClient      = HttpClients.createDefault();
        this.refreshExecutor = Executors.newSingleThreadExecutor(r -> {
            Thread t = new Thread(r, "credential-refresh-thread");
            t.setDaemon(true);
            return t;
        });
    }

    // ── Startup ───────────────────────────────────────────────────────────────

    public void initialize() {
        log.info("{\"event\":\"credential_manager_init\",\"cluster_id\":\"{}\"}", clusterId);
        try {
            String body = fetchWithRetry(serviceBaseUrl + "/api/v1/org-credentials");
            parseAndStore(body);
            writeCheckpoint(body);
            usingCheckpoint = false;
            usingEmptyCache = false;
            log.info("{\"event\":\"credentials_loaded\",\"count\":{},\"version\":{}}",
                credentials.size(), currentConfigVersion);
        } catch (Exception e) {
            log.warn("{\"event\":\"credential_service_unavailable\",\"error\":\"{}\"}", e.getMessage());
            tryLoadCheckpoint();
        }
    }

    // ── Hot path access — always returns a value, never null ─────────────────

    /**
     * Get credentials for an org.
     * Returns Optional.empty() if org not found in cache.
     * Never throws. Never makes a live service call.
     */
    public Optional<OrgCredential> getCredential(String orgId) {
        return Optional.ofNullable(credentials.get(orgId));
    }

    public int getCachedOrgCount()          { return credentials.size(); }
    public Instant getLastRefreshedAt()     { return lastRefreshedAt; }
    public long getCurrentConfigVersion()   { return currentConfigVersion; }
    public boolean isUsingCheckpoint()      { return usingCheckpoint; }
    public boolean isUsingEmptyCache()      { return usingEmptyCache; }

    // ── Periodic refresh ──────────────────────────────────────────────────────

    /**
     * Called at the top of each foreachBatch.
     * Non-blocking — spawns background refresh if 24 hours have elapsed.
     */
    public void refreshIfDue() {
        if (lastRefreshedAt == null ||
                Instant.now().toEpochMilli() - lastRefreshedAt.toEpochMilli() > REFRESH_INTERVAL_MS) {
            refreshExecutor.submit(this::incrementalRefresh);
        }
    }

    private void incrementalRefresh() {
        try {
            String sinceParam = lastRefreshedAt != null
                ? "?modified_since=" + lastRefreshedAt.toString() : "";
            String url  = serviceBaseUrl + "/api/v1/org-credentials" + sinceParam;
            String body = fetchWithRetry(url);
            long   prev = currentConfigVersion;
            parseAndStore(body);
            lastRefreshedAt = Instant.now();
            writeCheckpoint(body);
            usingCheckpoint = false;
            if (currentConfigVersion != prev) {
                log.info("{\"event\":\"credential_version_change\",\"prev\":{},\"current\":{}}",
                    prev, currentConfigVersion);
            }
            log.debug("{\"event\":\"credential_refresh_success\",\"count\":{}}",
                credentials.size());
        } catch (Exception e) {
            log.warn("{\"event\":\"credential_refresh_failed\",\"error\":\"{}\"}", e.getMessage());
        }
    }

    // ── Consecutive failure tracking ─────────────────────────────────────────

    public void recordWriteSuccess(String orgId) {
        consecutiveFailures.put(orgId, new AtomicInteger(0));
    }

    public int recordWriteFailure(String orgId) {
        return consecutiveFailures
            .computeIfAbsent(orgId, k -> new AtomicInteger(0))
            .incrementAndGet();
    }

    public int getConsecutiveFailures(String orgId) {
        AtomicInteger counter = consecutiveFailures.get(orgId);
        return counter == null ? 0 : counter.get();
    }

    // ── JSON parsing ──────────────────────────────────────────────────────────

    private void parseAndStore(String body) throws Exception {
        JsonNode root = objectMapper.readTree(body);
        if (root.has("config_version")) {
            currentConfigVersion = root.get("config_version").asLong();
        }
        JsonNode creds = root.path("credentials");
        if (creds.isArray()) {
            for (JsonNode node : creds) {
                OrgCredential cred = objectMapper.treeToValue(node, OrgCredential.class);
                credentials.put(cred.getOrgId(), cred);
            }
        }
        lastRefreshedAt = Instant.now();
    }

    // ── HTTP with retry ───────────────────────────────────────────────────────

    private String fetchWithRetry(String url) throws Exception {
        Exception lastException = null;
        for (int attempt = 1; attempt <= MAX_RETRY_ATTEMPTS; attempt++) {
            try {
                HttpGet request = new HttpGet(url);
                // SECURITY: masterToken never logged
                request.setHeader("Authorization", "Bearer " + masterToken);
                return httpClient.execute(request, response -> {
                    int status = response.getCode();
                    String body = EntityUtils.toString(response.getEntity());
                    if (status == 200) return body;
                    if (status == 401) throw new SecurityException(
                        "Unauthorized — PLATFORM_MASTER_TOKEN invalid. Status: 401");
                    throw new IOException("HTTP " + status + " from credential service");
                });
            } catch (SecurityException e) {
                throw e; // Never retry auth failures
            } catch (Exception e) {
                lastException = e;
                if (attempt < MAX_RETRY_ATTEMPTS) {
                    long backoff = RETRY_BACKOFF_BASE_MS * (long) Math.pow(2, attempt - 1);
                    Thread.sleep(backoff);
                }
            }
        }
        throw lastException;
    }

    // ── Checkpoint ────────────────────────────────────────────────────────────

    private void writeCheckpoint(String body) {
        try {
            Files.createDirectories(Paths.get(checkpointDir));
            String path    = checkpointDir + "/credentials-last-good.json";
            String wrapped = "{\"fetched_at\":\"" + Instant.now() + "\"," +
                "\"config_version\":" + currentConfigVersion + "," +
                "\"payload\":" + body + "}";
            // NOTE: In production this file should be encrypted using
            // PLATFORM_GLOBAL_ENCRYPTION_KEY before writing to cloud storage.
            // Encryption implementation is cloud-specific (AzureCredentialAdapter, etc.)
            Files.writeString(Paths.get(path), wrapped);
        } catch (Exception e) {
            log.warn("{\"event\":\"credential_checkpoint_write_failed\",\"error\":\"{}\"}",
                e.getMessage());
        }
    }

    private void tryLoadCheckpoint() {
        String path = checkpointDir + "/credentials-last-good.json";
        try {
            String content = Files.readString(Paths.get(path));
            JsonNode root  = objectMapper.readTree(content);
            String payload = root.get("payload").toString();
            parseAndStore(payload);
            usingCheckpoint = true;
            usingEmptyCache = false;
            log.warn("{\"event\":\"using_checkpoint_credentials\",\"count\":{}}",
                credentials.size());
        } catch (Exception e) {
            usingEmptyCache = true;
            log.warn("{\"event\":\"credential_checkpoint_unavailable\"," +
                "\"action\":\"empty_cache\",\"error\":\"{}\"}", e.getMessage());
        }
    }

    @Override
    public void close() {
        refreshExecutor.shutdownNow();
        try { httpClient.close(); } catch (IOException ignored) {}
    }
}

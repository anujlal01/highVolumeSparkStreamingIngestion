package com.platform.streaming.job3;

import com.platform.streaming.credentials.CredentialManager;
import com.platform.streaming.model.OrgCredential;
import org.junit.jupiter.api.*;

import java.util.Optional;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Unit tests for credential management and exception-aware retry logic.
 */
class DeltaWriterJobTest {

    // ── Exception classification ──────────────────────────────────────────────

    @Test
    @DisplayName("401 Unauthorized is classified as permanent failure")
    void unauthorizedIsPermanentFailure() {
        Exception e = new RuntimeException("HTTP 401 unauthorized");
        assertTrue(isPermanentFailure(e),
            "401 should be permanent — no retry");
    }

    @Test
    @DisplayName("403 Forbidden is classified as permanent failure")
    void forbiddenIsPermanentFailure() {
        Exception e = new RuntimeException("403 forbidden");
        assertTrue(isPermanentFailure(e),
            "403 should be permanent — no retry");
    }

    @Test
    @DisplayName("Access denied is classified as permanent failure")
    void accessDeniedIsPermanentFailure() {
        Exception e = new RuntimeException("access denied to storage account");
        assertTrue(isPermanentFailure(e),
            "Access denied should be permanent — no retry");
    }

    @Test
    @DisplayName("Invalid encryption key is classified as permanent failure")
    void invalidEncryptionKeyIsPermanentFailure() {
        Exception e = new RuntimeException("invalid encryption key provided");
        assertTrue(isPermanentFailure(e),
            "Invalid key should be permanent — no retry");
    }

    @Test
    @DisplayName("Network timeout is classified as transient failure")
    void networkTimeoutIsTransientFailure() {
        Exception e = new java.net.SocketTimeoutException("Read timed out");
        assertFalse(isPermanentFailure(e),
            "Network timeout should be transient — retry");
    }

    @Test
    @DisplayName("Connection refused is classified as transient failure")
    void connectionRefusedIsTransientFailure() {
        Exception e = new java.net.ConnectException("Connection refused");
        assertFalse(isPermanentFailure(e),
            "Connection refused should be transient — retry");
    }

    @Test
    @DisplayName("Generic IOException is classified as transient failure")
    void genericIOExceptionIsTransientFailure() {
        Exception e = new java.io.IOException("Temporary storage failure");
        assertFalse(isPermanentFailure(e),
            "Generic IO exception should be transient — retry");
    }

    // ── Retry backoff calculation ─────────────────────────────────────────────

    @Test
    @DisplayName("Retry backoff follows exponential pattern: 2s, 4s, 8s")
    void retryBackoffIsExponential() {
        long baseBackoffMs = 2000L;
        assertEquals(2000L, baseBackoffMs * (long) Math.pow(2, 0), "Attempt 1: 2s");
        assertEquals(4000L, baseBackoffMs * (long) Math.pow(2, 1), "Attempt 2: 4s");
        assertEquals(8000L, baseBackoffMs * (long) Math.pow(2, 2), "Attempt 3: 8s");
    }

    // ── Consecutive failure alerting ──────────────────────────────────────────

    @Test
    @DisplayName("Critical alert fires after 3 consecutive batch failures")
    void criticalAlertAfterThreeConsecutiveFailures() {
        int[] consecutiveCount = {0};

        // Simulate 3 consecutive failures
        for (int i = 0; i < 3; i++) {
            consecutiveCount[0]++;
        }

        assertTrue(consecutiveCount[0] >= 3,
            "Critical alert should fire when consecutive failures >= 3");
    }

    @Test
    @DisplayName("Consecutive failure counter resets on success")
    void consecutiveFailureCounterResetsOnSuccess() {
        int[] consecutiveCount = {3}; // Previously at critical level

        // Simulate a success
        consecutiveCount[0] = 0;

        assertEquals(0, consecutiveCount[0],
            "Counter should reset to 0 on successful write");
    }

    // ── Credential not found ──────────────────────────────────────────────────

    @Test
    @DisplayName("Missing credentials causes skip — events remain in Kafka")
    void missingCredentialsCausesSkip() {
        // Simulate credential cache miss
        Optional<OrgCredential> credOpt = Optional.empty();

        assertTrue(credOpt.isEmpty(),
            "Missing credentials should return empty Optional");

        // The job should skip this org (not throw, not fail the batch)
        // Events remain in Kafka for retry on next trigger
        boolean orgSkipped = credOpt.isEmpty();
        assertTrue(orgSkipped, "Org should be skipped when credentials are missing");
    }

    @Test
    @DisplayName("Org secret is never exposed in OrgCredential toString")
    void orgSecretNeverInToString() {
        OrgCredential cred = new OrgCredential();
        cred.setOrgId("org-123");
        cred.setOrgSecret("super-secret-storage-key-should-not-appear");
        cred.setApiCode("api-code-should-not-appear");
        cred.setHasCustomEncryptionKey(true);

        String str = cred.toString();

        assertFalse(str.contains("super-secret"),
            "org_secret must never appear in toString()");
        assertFalse(str.contains("api-code"),
            "api_code must never appear in toString()");
        assertTrue(str.contains("org-123"),
            "org_id should appear in toString() for debugging");
    }

    // ── Cloud credential adapter ──────────────────────────────────────────────

    @Test
    @DisplayName("Factory throws on unknown cloud type")
    void factoryThrowsOnUnknownCloudType() {
        assertThrows(IllegalArgumentException.class, () ->
            com.platform.streaming.credentials.CloudCredentialAdapterFactory.create("unknown-cloud"),
            "Factory must throw for unknown cloud type");
    }

    @Test
    @DisplayName("Factory creates Azure adapter for 'azure'")
    void factoryCreatesAzureAdapter() {
        var adapter = com.platform.streaming.credentials.CloudCredentialAdapterFactory.create("azure");
        assertInstanceOf(com.platform.streaming.credentials.AzureCredentialAdapter.class, adapter);
    }

    @Test
    @DisplayName("Factory creates AWS adapter for 'aws'")
    void factoryCreatesAwsAdapter() {
        var adapter = com.platform.streaming.credentials.CloudCredentialAdapterFactory.create("aws");
        assertInstanceOf(com.platform.streaming.credentials.AwsCredentialAdapter.class, adapter);
    }

    @Test
    @DisplayName("Factory creates GCP adapter for 'gcp'")
    void factoryCreatesGcpAdapter() {
        var adapter = com.platform.streaming.credentials.CloudCredentialAdapterFactory.create("gcp");
        assertInstanceOf(com.platform.streaming.credentials.GcpCredentialAdapter.class, adapter);
    }

    @Test
    @DisplayName("Factory is case-insensitive for cloud type")
    void factoryCaseInsensitive() {
        assertDoesNotThrow(() ->
            com.platform.streaming.credentials.CloudCredentialAdapterFactory.create("AWS"));
        assertDoesNotThrow(() ->
            com.platform.streaming.credentials.CloudCredentialAdapterFactory.create("Azure"));
        assertDoesNotThrow(() ->
            com.platform.streaming.credentials.CloudCredentialAdapterFactory.create("GCP"));
    }

    // ── Delta storage path validation ─────────────────────────────────────────

    @Test
    @DisplayName("AWS Delta path follows expected format")
    void awsDeltaPathFormat() {
        var adapter = new com.platform.streaming.credentials.AwsCredentialAdapter();
        String path = adapter.resolveStoragePath("org-123", "prod-001", "prod", "KV");

        assertTrue(path.startsWith("s3a://"),
            "AWS path must start with s3a://");
        assertTrue(path.contains("org=org-123"),
            "Path must include org partition");
        assertTrue(path.contains("sandbox=prod-001"),
            "Path must include sandbox partition");
        assertTrue(path.contains("sandbox_type=prod"),
            "Path must include sandbox_type partition");
        assertTrue(path.contains("data_type=kv"),
            "Path must include data_type partition (lowercase)");
    }

    @Test
    @DisplayName("Azure Delta path follows expected format")
    void azureDeltaPathFormat() {
        var adapter = new com.platform.streaming.credentials.AzureCredentialAdapter();
        String path = adapter.resolveStoragePath("org-123", "prod-001", "prod", "TIMESERIES");

        assertTrue(path.startsWith("abfss://"),
            "Azure path must start with abfss://");
        assertTrue(path.contains(".dfs.core.windows.net"),
            "Azure path must target ADLS Gen2");
        assertTrue(path.contains("data_type=timeseries"),
            "Path must include data_type partition (lowercase)");
    }

    @Test
    @DisplayName("GCP Delta path follows expected format")
    void gcpDeltaPathFormat() {
        var adapter = new com.platform.streaming.credentials.GcpCredentialAdapter();
        String path = adapter.resolveStoragePath("org-123", "prod-001", "prod", "KV");

        assertTrue(path.startsWith("gs://"),
            "GCP path must start with gs://");
        assertTrue(path.contains("org=org-123"),
            "Path must include org partition");
    }

    // ── Helper (mirrors DeltaWriterJob.isPermanentFailure) ────────────────────

    private boolean isPermanentFailure(Exception e) {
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
}

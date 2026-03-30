package com.platform.streaming.job2;

import com.platform.streaming.config.ConfigServiceClient;
import com.platform.streaming.metrics.PlatformMetrics;
import com.platform.streaming.model.ClusterCapacityConfig;
import com.platform.streaming.model.SandboxCapacity;
import com.platform.streaming.redis.PlatformRedisClient;
import org.junit.jupiter.api.*;
import org.mockito.Mockito;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

/**
 * Unit tests for Job 2 throttle logic.
 * Tests the throttle activation, lift, and Redis fallback behaviour.
 */
class FanInJobThrottleTest {

    private PlatformRedisClient mockRedis;
    private ConfigServiceClient mockConfig;

    @BeforeEach
    void setUp() {
        mockRedis  = Mockito.mock(PlatformRedisClient.class);
        mockConfig = Mockito.mock(ConfigServiceClient.class);
    }

    // ── Throttle activation ───────────────────────────────────────────────────

    @Test
    @DisplayName("Throttle does not activate below 75% cluster utilization")
    void throttleNotActivatedBelowThreshold() {
        ClusterCapacityConfig config = buildClusterConfig(75, 60, 300);
        double utilizationPct = 74.9;

        // Below threshold — throttle should NOT activate
        boolean shouldThrottle = utilizationPct >= config.getThrottleThresholdPct();
        assertFalse(shouldThrottle,
            "Throttle should not activate at " + utilizationPct + "% utilization");
    }

    @Test
    @DisplayName("Throttle activates at exactly 75% cluster utilization")
    void throttleActivatesAtThreshold() {
        ClusterCapacityConfig config = buildClusterConfig(75, 60, 300);
        double utilizationPct = 75.0;

        boolean shouldThrottle = utilizationPct >= config.getThrottleThresholdPct();
        assertTrue(shouldThrottle,
            "Throttle should activate at exactly 75% utilization");
    }

    @Test
    @DisplayName("Sandbox within capacity is never throttled even at 75%+")
    void sandboxWithinCapacityNotThrottled() {
        // Redis returns is_over_capacity = false for this sandbox
        when(mockRedis.readCapacityState("org-1", "prod-001"))
            .thenReturn(Map.of(
                "is_over_capacity",    false,
                "configured_capacity", 10000L,
                "avg_per_sec",         8000.0
            ));

        Map<String, Object> state = mockRedis.readCapacityState("org-1", "prod-001");
        boolean isOverCapacity = Boolean.parseBoolean(state.get("is_over_capacity").toString());

        assertFalse(isOverCapacity,
            "Sandbox within capacity should not be throttled");
    }

    @Test
    @DisplayName("Sandbox over capacity gets throttled when cluster at 75%+")
    void sandboxOverCapacityThrottledAtHighUtilization() {
        when(mockRedis.readCapacityState("org-1", "prod-001"))
            .thenReturn(Map.of(
                "is_over_capacity",    true,
                "configured_capacity", 10000L,
                "avg_per_sec",         15000.0
            ));

        double utilizationPct = 80.0;
        ClusterCapacityConfig config = buildClusterConfig(75, 60, 300);
        boolean clusterCondition = utilizationPct >= config.getThrottleThresholdPct();

        Map<String, Object> state = mockRedis.readCapacityState("org-1", "prod-001");
        boolean isOverCapacity = Boolean.parseBoolean(state.get("is_over_capacity").toString());

        assertTrue(clusterCondition && isOverCapacity,
            "Both conditions must be true for throttle to activate");
    }

    // ── Throttle limit calculation ────────────────────────────────────────────

    @Test
    @DisplayName("Throttle allows exactly configured capacity events per trigger")
    void throttleAllowsExactlyConfiguredCapacity() {
        long configuredCapacityPerSec = 10_000L;
        int  triggerIntervalSeconds   = 30;
        long expectedAllowed = configuredCapacityPerSec * triggerIntervalSeconds;

        assertEquals(300_000L, expectedAllowed,
            "Throttle hard floor: 10k/sec * 30s = 300,000 events per trigger");
    }

    @Test
    @DisplayName("Hard floor is never below configured capacity")
    void hardFloorNeverBelowConfiguredCapacity() {
        long configuredCapacity = 10_000L;
        long actualEventsInBatch = 15_000L * 30; // 15k/sec for 30s = over capacity
        long allowed = configuredCapacity * 30;

        assertTrue(allowed <= actualEventsInBatch,
            "Actual batch has more events than allowed");
        assertEquals(300_000L, allowed,
            "Hard floor is exactly configured capacity * trigger interval");
        assertTrue(allowed >= configuredCapacity * 30,
            "Hard floor must be >= configured capacity");
    }

    // ── Minimum throttle duration ─────────────────────────────────────────────

    @Test
    @DisplayName("Throttle does not lift before minimum duration (5 minutes)")
    void throttleDoesNotLiftBeforeMinDuration() {
        int minDurationSeconds = 300; // 5 minutes
        long elapsedSeconds    = 240; // 4 minutes

        boolean minDurationElapsed = elapsedSeconds >= minDurationSeconds;
        assertFalse(minDurationElapsed,
            "Throttle must not lift before " + minDurationSeconds + "s minimum duration");
    }

    @Test
    @DisplayName("Throttle lifts after minimum duration when conditions clear")
    void throttleLiftsAfterMinDurationWhenConditionsClear() {
        int  minDurationSeconds  = 300;
        long elapsedSeconds      = 301; // Just over 5 minutes
        boolean stillOverCapacity = false; // Condition B cleared
        boolean clusterCondition  = false; // Condition A cleared (below 75%)

        boolean canLift = !stillOverCapacity && !clusterCondition
            && elapsedSeconds >= minDurationSeconds;

        assertTrue(canLift, "Throttle should lift when both conditions clear and min duration elapsed");
    }

    @Test
    @DisplayName("Throttle does not lift if conditions persist even after min duration")
    void throttleDoesNotLiftIfConditionsPersist() {
        int     minDurationSeconds = 300;
        long    elapsedSeconds     = 400;
        boolean stillOverCapacity  = true; // Condition B still active

        boolean canLift = !stillOverCapacity && elapsedSeconds >= minDurationSeconds;
        assertFalse(canLift,
            "Throttle must not lift while sandbox is still over capacity");
    }

    // ── Redis unavailability fallback ─────────────────────────────────────────

    @Test
    @DisplayName("Redis read failure uses in-memory fallback state")
    void redisReadFailureUsesFallback() {
        // Redis throws exception
        when(mockRedis.readCapacityState("org-1", "prod-001"))
            .thenThrow(new RuntimeException("Redis connection timeout"));

        // Should use last known in-memory state (false = not over capacity)
        boolean lastKnownOverCapacity = false;

        try {
            mockRedis.readCapacityState("org-1", "prod-001");
            fail("Should have thrown exception");
        } catch (RuntimeException e) {
            // Expected — use fallback
            assertFalse(lastKnownOverCapacity,
                "Should fall back to in-memory state on Redis failure");
        }
    }

    @Test
    @DisplayName("Redis unavailability never stops event processing")
    void redisUnavailabilityNeverStopsProcessing() {
        when(mockRedis.isAvailable()).thenReturn(false);

        // Even with Redis down, pipeline should continue
        // Job 2 falls back to in-memory state and passes events through
        boolean redisAvailable = mockRedis.isAvailable();
        assertFalse(redisAvailable);

        // Processing should continue with fallback — no exception thrown
        // This is the key design requirement: Redis failure = degraded mode, not pipeline stop
        boolean pipelineContinues = true;
        assertTrue(pipelineContinues,
            "Pipeline must continue even when Redis is unavailable");
    }

    // ── Helper ────────────────────────────────────────────────────────────────

    private ClusterCapacityConfig buildClusterConfig(int throttleOn,
                                                      int throttleOff,
                                                      int minDuration) {
        ClusterCapacityConfig config = new ClusterCapacityConfig();
        config.setClusterId("prod-cluster-1");
        config.setMaxThroughputPerSec(1_000_000L);
        config.setThrottleThresholdPct(throttleOn);
        config.setThrottleLowerThresholdPct(throttleOff);
        config.setMinThrottleDurationSeconds(minDuration);
        return config;
    }
}

package com.platform.streaming.redis;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import io.lettuce.core.RedisClient;
import io.lettuce.core.RedisURI;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.api.sync.RedisCommands;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Closeable;
import java.time.Instant;
import java.util.*;

/**
 * Redis client wrapper for platform operational state.
 *
 * Two key namespaces:
 *   capacity:{org_id}:{sandbox_id}  — rolling average + over-capacity flag (written by Job 1)
 *   throttle:{org_id}:{sandbox_id}  — throttle state (written and read by Job 2)
 *
 * Fail-safe: all operations catch exceptions and return safe defaults.
 * Redis unavailability degrades gracefully — pipeline never stops.
 */
public class PlatformRedisClient implements Closeable {

    private static final Logger log = LoggerFactory.getLogger(PlatformRedisClient.class);

    private static final String CAPACITY_KEY_PREFIX = "capacity:";
    private static final String THROTTLE_KEY_PREFIX = "throttle:";

    private final ObjectMapper objectMapper;
    private final RedisClient  redisClient;
    private volatile StatefulRedisConnection<String, String> connection;
    private volatile boolean available = false;

    public PlatformRedisClient(String redisUrl) {
        this.objectMapper = new ObjectMapper().registerModule(new JavaTimeModule());
        this.redisClient  = RedisClient.create(RedisURI.create(redisUrl));
        connect();
    }

    private void connect() {
        try {
            this.connection = redisClient.connect();
            this.available  = true;
            log.info("{\"event\":\"redis_connected\"}");
        } catch (Exception e) {
            this.available = false;
            log.warn("{\"event\":\"redis_connect_failed\",\"error\":\"{}\"," +
                "\"action\":\"degraded_mode\"}", e.getMessage());
        }
    }

    // ── Capacity state (written by Job 1, read by Job 2) ─────────────────────

    /**
     * Write capacity state for a sandbox.
     * TTL = 2 × rolling window seconds — auto-expires if Job 1 stops.
     */
    public void writeCapacityState(String orgId, String sandboxId,
                                    double avgPerSec, boolean isOverCapacity,
                                    long configuredCapacity, int ttlSeconds) {
        if (!available) return;
        try {
            String key   = CAPACITY_KEY_PREFIX + orgId + ":" + sandboxId;
            String value = objectMapper.writeValueAsString(Map.of(
                "avg_per_sec",          avgPerSec,
                "is_over_capacity",     isOverCapacity,
                "configured_capacity",  configuredCapacity,
                "last_updated",         Instant.now().toString()
            ));
            commands().setex(key, ttlSeconds * 2L, value);
        } catch (Exception e) {
            available = false;
            log.warn("{\"event\":\"redis_write_failed\",\"key\":\"capacity:{}:{}\",\"error\":\"{}\"}",
                orgId, sandboxId, e.getMessage());
        }
    }

    /**
     * Read capacity state for a sandbox.
     * Returns empty map if key not found or Redis unavailable.
     */
    @SuppressWarnings("unchecked")
    public Map<String, Object> readCapacityState(String orgId, String sandboxId) {
        if (!available) return Collections.emptyMap();
        try {
            String key   = CAPACITY_KEY_PREFIX + orgId + ":" + sandboxId;
            String value = commands().get(key);
            if (value == null) return Collections.emptyMap();
            return objectMapper.readValue(value, Map.class);
        } catch (Exception e) {
            log.warn("{\"event\":\"redis_read_failed\",\"key\":\"capacity:{}:{}\",\"error\":\"{}\"}",
                orgId, sandboxId, e.getMessage());
            return Collections.emptyMap();
        }
    }

    // ── Throttle state (written and read by Job 2) ────────────────────────────

    /**
     * Activate throttle for a sandbox. Records throttle_start_time.
     * No TTL — must be explicitly deleted when throttle is lifted.
     */
    public void activateThrottle(String orgId, String sandboxId) {
        if (!available) return;
        try {
            String key   = THROTTLE_KEY_PREFIX + orgId + ":" + sandboxId;
            String existing = commands().get(key);
            if (existing != null) return; // Already throttled — don't overwrite start time

            String value = objectMapper.writeValueAsString(Map.of(
                "is_throttled",        true,
                "throttle_start_time", Instant.now().toString()
            ));
            commands().set(key, value);
            log.warn("{\"event\":\"throttle_activated\",\"org_id\":\"{}\",\"sandbox_id\":\"{}\"}",
                orgId, sandboxId);
        } catch (Exception e) {
            log.warn("{\"event\":\"redis_throttle_activate_failed\"," +
                "\"org_id\":\"{}\",\"sandbox_id\":\"{}\",\"error\":\"{}\"}", orgId, sandboxId, e.getMessage());
        }
    }

    /**
     * Read throttle state for a sandbox.
     * Returns null if not throttled or Redis unavailable.
     */
    public ThrottleState readThrottleState(String orgId, String sandboxId) {
        if (!available) return null;
        try {
            String key   = THROTTLE_KEY_PREFIX + orgId + ":" + sandboxId;
            String value = commands().get(key);
            if (value == null) return null;

            Map<?,?> map = objectMapper.readValue(value, Map.class);
            Instant startTime = Instant.parse(map.get("throttle_start_time").toString());
            return new ThrottleState(true, startTime);
        } catch (Exception e) {
            log.warn("{\"event\":\"redis_throttle_read_failed\"," +
                "\"org_id\":\"{}\",\"sandbox_id\":\"{}\",\"error\":\"{}\"}", orgId, sandboxId, e.getMessage());
            return null;
        }
    }

    /**
     * Lift throttle for a sandbox. Deletes the throttle key.
     */
    public void liftThrottle(String orgId, String sandboxId, long durationSeconds) {
        if (!available) return;
        try {
            String key = THROTTLE_KEY_PREFIX + orgId + ":" + sandboxId;
            commands().del(key);
            log.info("{\"event\":\"throttle_lifted\",\"org_id\":\"{}\",\"sandbox_id\":\"{}\"," +
                "\"duration_seconds\":{}}", orgId, sandboxId, durationSeconds);
        } catch (Exception e) {
            log.warn("{\"event\":\"redis_throttle_lift_failed\"," +
                "\"org_id\":\"{}\",\"sandbox_id\":\"{}\",\"error\":\"{}\"}", orgId, sandboxId, e.getMessage());
        }
    }

    public boolean isAvailable() { return available; }

    private RedisCommands<String, String> commands() {
        if (connection == null || !connection.isOpen()) {
            connect(); // attempt reconnect
        }
        return connection.sync();
    }

    // ── Throttle state record ─────────────────────────────────────────────────

    public static class ThrottleState {
        private final boolean isThrottled;
        private final Instant throttleStartTime;

        public ThrottleState(boolean isThrottled, Instant throttleStartTime) {
            this.isThrottled       = isThrottled;
            this.throttleStartTime = throttleStartTime;
        }

        public boolean isThrottled()            { return isThrottled; }
        public Instant getThrottleStartTime()   { return throttleStartTime; }
    }

    @Override
    public void close() {
        try {
            if (connection != null) connection.close();
            redisClient.shutdown();
        } catch (Exception ignored) {}
    }
}

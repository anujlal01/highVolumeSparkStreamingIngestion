package com.platform.streaming.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;

/**
 * Cluster maximum throughput and throttle thresholds from Config Service B.
 * All thresholds are configurable — not hardcoded in the Spark job.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public class ClusterCapacityConfig {

    @JsonProperty("config_version")
    private long configVersion;

    @JsonProperty("cluster_id")
    private String clusterId;

    /** Maximum sustainable throughput in events/sec for this cluster. */
    @JsonProperty("max_throughput_per_sec")
    private long maxThroughputPerSec;

    /** Throttle activates when utilization reaches this %. Default: 75 */
    @JsonProperty("throttle_threshold_pct")
    private int throttleThresholdPct = 75;

    /** Throttle lifts when utilization drops to this %. Default: 60 */
    @JsonProperty("throttle_lower_threshold_pct")
    private int throttleLowerThresholdPct = 60;

    /** Minimum seconds a sandbox stays throttled. Default: 300 (5 min) */
    @JsonProperty("min_throttle_duration_seconds")
    private int minThrottleDurationSeconds = 300;

    public long getConfigVersion()              { return configVersion; }
    public String getClusterId()                { return clusterId; }
    public long getMaxThroughputPerSec()        { return maxThroughputPerSec; }
    public int getThrottleThresholdPct()        { return throttleThresholdPct; }
    public int getThrottleLowerThresholdPct()   { return throttleLowerThresholdPct; }
    public int getMinThrottleDurationSeconds()  { return minThrottleDurationSeconds; }

    public void setConfigVersion(long v)                    { this.configVersion = v; }
    public void setClusterId(String clusterId)              { this.clusterId = clusterId; }
    public void setMaxThroughputPerSec(long max)            { this.maxThroughputPerSec = max; }
    public void setThrottleThresholdPct(int pct)            { this.throttleThresholdPct = pct; }
    public void setThrottleLowerThresholdPct(int pct)       { this.throttleLowerThresholdPct = pct; }
    public void setMinThrottleDurationSeconds(int secs)     { this.minThrottleDurationSeconds = secs; }

    @Override
    public String toString() {
        return String.format(
            "ClusterCapacityConfig{clusterId=%s, maxThroughput=%d, " +
            "throttleOn=%d%%, throttleOff=%d%%, minDuration=%ds, version=%d}",
            clusterId, maxThroughputPerSec, throttleThresholdPct,
            throttleLowerThresholdPct, minThrottleDurationSeconds, configVersion);
    }
}

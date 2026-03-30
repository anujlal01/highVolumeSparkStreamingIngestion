package com.platform.streaming.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;
import java.time.Instant;

/**
 * Sandbox capacity configuration from Config Service B.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public class SandboxCapacity {

    @JsonProperty("config_version")
    private long configVersion;

    @JsonProperty("org_id")
    private String orgId;

    @JsonProperty("sandbox_id")
    private String sandboxId;

    @JsonProperty("sandbox_type")
    private String sandboxType;

    @JsonProperty("is_production")
    private boolean isProduction;

    @JsonProperty("configured_capacity_per_sec")
    private long configuredCapacityPerSec;

    @JsonProperty("is_enabled")
    private boolean isEnabled;

    @JsonProperty("last_modified")
    private Instant lastModified;

    /** Composite cache key: org_id:sandbox_id */
    public String cacheKey() {
        return orgId + ":" + sandboxId;
    }

    public long getConfigVersion()              { return configVersion; }
    public String getOrgId()                    { return orgId; }
    public String getSandboxId()                { return sandboxId; }
    public String getSandboxType()              { return sandboxType; }
    public boolean isProduction()               { return isProduction; }
    public long getConfiguredCapacityPerSec()   { return configuredCapacityPerSec; }
    public boolean isEnabled()                  { return isEnabled; }
    public Instant getLastModified()            { return lastModified; }

    public void setConfigVersion(long v)                    { this.configVersion = v; }
    public void setOrgId(String orgId)                      { this.orgId = orgId; }
    public void setSandboxId(String sandboxId)              { this.sandboxId = sandboxId; }
    public void setSandboxType(String sandboxType)          { this.sandboxType = sandboxType; }
    public void setProduction(boolean production)           { this.isProduction = production; }
    public void setConfiguredCapacityPerSec(long capacity)  { this.configuredCapacityPerSec = capacity; }
    public void setEnabled(boolean enabled)                 { this.isEnabled = enabled; }
    public void setLastModified(Instant lastModified)       { this.lastModified = lastModified; }

    @Override
    public String toString() {
        return String.format(
            "SandboxCapacity{orgId=%s, sandboxId=%s, capacityPerSec=%d, enabled=%b, version=%d}",
            orgId, sandboxId, configuredCapacityPerSec, isEnabled, configVersion);
    }
}

package com.platform.streaming.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;

/**
 * Fixed platform JSON envelope schema.
 * payload is an opaque JSON string — platform never parses it.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public class PlatformEvent {

    @JsonProperty("org_id")
    private String orgId;

    @JsonProperty("sandbox_id")
    private String sandboxId;

    @JsonProperty("sandbox_type")
    private String sandboxType;

    @JsonProperty("is_production")
    private boolean isProduction;

    @JsonProperty("event_type")
    private String eventType; // KV or TIMESERIES

    @JsonProperty("event_timestamp")
    private long eventTimestamp; // Unix epoch milliseconds

    @JsonProperty("payload")
    private String payload; // Org-specific JSON string — opaque to platform

    // ── Spark schema ─────────────────────────────────────────────────────────
    public static final StructType SCHEMA = new StructType()
            .add("org_id",          DataTypes.StringType,  false)
            .add("sandbox_id",      DataTypes.StringType,  false)
            .add("sandbox_type",    DataTypes.StringType,  false)
            .add("is_production",   DataTypes.BooleanType, false)
            .add("event_type",      DataTypes.StringType,  false)
            .add("event_timestamp", DataTypes.LongType,    false)
            .add("payload",         DataTypes.StringType,  false);

    // ── Event type constants ──────────────────────────────────────────────────
    public static final String EVENT_TYPE_KV         = "KV";
    public static final String EVENT_TYPE_TIMESERIES = "TIMESERIES";

    // ── Getters ───────────────────────────────────────────────────────────────
    public String getOrgId()          { return orgId; }
    public String getSandboxId()      { return sandboxId; }
    public String getSandboxType()    { return sandboxType; }
    public boolean isProduction()     { return isProduction; }
    public String getEventType()      { return eventType; }
    public long getEventTimestamp()   { return eventTimestamp; }
    public String getPayload()        { return payload; }

    // ── Setters ───────────────────────────────────────────────────────────────
    public void setOrgId(String orgId)               { this.orgId = orgId; }
    public void setSandboxId(String sandboxId)       { this.sandboxId = sandboxId; }
    public void setSandboxType(String sandboxType)   { this.sandboxType = sandboxType; }
    public void setProduction(boolean production)    { this.isProduction = production; }
    public void setEventType(String eventType)       { this.eventType = eventType; }
    public void setEventTimestamp(long ts)           { this.eventTimestamp = ts; }
    public void setPayload(String payload)           { this.payload = payload; }

    @Override
    public String toString() {
        return String.format(
            "PlatformEvent{orgId=%s, sandboxId=%s, sandboxType=%s, " +
            "isProduction=%b, eventType=%s, eventTimestamp=%d}",
            orgId, sandboxId, sandboxType, isProduction, eventType, eventTimestamp
            // payload intentionally omitted — may be large
        );
    }
}

package com.platform.streaming.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;
import java.time.Instant;

/**
 * Organization-to-cluster mapping from Config Service A.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public class ClusterMapping {

    @JsonProperty("config_version")
    private long configVersion;

    @JsonProperty("org_id")
    private String orgId;

    @JsonProperty("cluster_id")
    private String clusterId;

    @JsonProperty("fanin_topic")
    private String faninTopic;

    @JsonProperty("org_kafka_topic")
    private String orgKafkaTopic;

    @JsonProperty("is_default_cluster")
    private boolean isDefaultCluster;

    @JsonProperty("effective_from")
    private Instant effectiveFrom;

    @JsonProperty("last_modified")
    private Instant lastModified;

    public long getConfigVersion()      { return configVersion; }
    public String getOrgId()            { return orgId; }
    public String getClusterId()        { return clusterId; }
    public String getFaninTopic()       { return faninTopic; }
    public String getOrgKafkaTopic()    { return orgKafkaTopic; }
    public boolean isDefaultCluster()   { return isDefaultCluster; }
    public Instant getEffectiveFrom()   { return effectiveFrom; }
    public Instant getLastModified()    { return lastModified; }

    public void setConfigVersion(long v)         { this.configVersion = v; }
    public void setOrgId(String orgId)           { this.orgId = orgId; }
    public void setClusterId(String clusterId)   { this.clusterId = clusterId; }
    public void setFaninTopic(String t)          { this.faninTopic = t; }
    public void setOrgKafkaTopic(String t)       { this.orgKafkaTopic = t; }
    public void setDefaultCluster(boolean d)     { this.isDefaultCluster = d; }
    public void setEffectiveFrom(Instant i)      { this.effectiveFrom = i; }
    public void setLastModified(Instant i)       { this.lastModified = i; }

    @Override
    public String toString() {
        return String.format("ClusterMapping{orgId=%s, clusterId=%s, topic=%s, version=%d}",
            orgId, clusterId, orgKafkaTopic, configVersion);
    }
}

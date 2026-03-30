package com.platform.streaming.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;
import java.time.Instant;

/**
 * Per-org credentials from the Credential Service.
 * SECURITY: org_secret and api_code are never logged.
 * toString() is redacted.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public class OrgCredential {

    @JsonProperty("config_version")
    private long configVersion;

    @JsonProperty("org_id")
    private String orgId;

    /** Storage access credential — NEVER LOG. Format is cloud-specific. */
    @JsonProperty("org_secret")
    private String orgSecret;

    /**
     * KMS key reference for Delta file encryption.
     * null if org has no custom key — use PLATFORM_GLOBAL_ENCRYPTION_KEY.
     */
    @JsonProperty("org_encryption_key")
    private String orgEncryptionKey;

    /** Org webhook API key — NEVER LOG. */
    @JsonProperty("api_code")
    private String apiCode;

    @JsonProperty("has_custom_encryption_key")
    private boolean hasCustomEncryptionKey;

    @JsonProperty("last_modified")
    private Instant lastModified;

    public long getConfigVersion()              { return configVersion; }
    public String getOrgId()                    { return orgId; }
    public String getOrgSecret()                { return orgSecret; }
    public String getOrgEncryptionKey()         { return orgEncryptionKey; }
    public String getApiCode()                  { return apiCode; }
    public boolean isHasCustomEncryptionKey()   { return hasCustomEncryptionKey; }
    public Instant getLastModified()            { return lastModified; }

    public void setConfigVersion(long v)                        { this.configVersion = v; }
    public void setOrgId(String orgId)                          { this.orgId = orgId; }
    public void setOrgSecret(String orgSecret)                  { this.orgSecret = orgSecret; }
    public void setOrgEncryptionKey(String key)                 { this.orgEncryptionKey = key; }
    public void setApiCode(String apiCode)                      { this.apiCode = apiCode; }
    public void setHasCustomEncryptionKey(boolean hasKey)       { this.hasCustomEncryptionKey = hasKey; }
    public void setLastModified(Instant lastModified)           { this.lastModified = lastModified; }

    /**
     * Redacted toString — safe to log.
     * org_secret and api_code are intentionally omitted.
     */
    @Override
    public String toString() {
        return String.format(
            "OrgCredential{orgId=%s, hasCustomEncryptionKey=%b, version=%d, modified=%s}",
            orgId, hasCustomEncryptionKey, configVersion, lastModified);
    }
}

package com.platform.streaming.credentials;

import com.platform.streaming.model.OrgCredential;
import org.apache.spark.sql.SparkSession;

/**
 * Cloud-specific credential adapter interface.
 * One implementation per cloud: Azure, AWS, GCP.
 *
 * Instantiated via CloudCredentialAdapterFactory based on CLUSTER_CLOUD_TYPE.
 * All other code is cloud-agnostic — only this interface and factory know the cloud.
 */
public interface CloudCredentialAdapter {

    /**
     * Configure Spark session to write to this org's cloud storage.
     * Called once per org per foreachBatch before the Delta write.
     *
     * @param spark     The active SparkSession
     * @param orgId     Organization identifier (for logging only)
     * @param credential Org credentials from CredentialManager
     */
    void configureStorageAccess(SparkSession spark,
                                 String orgId,
                                 OrgCredential credential);

    /**
     * Resolve the encryption key to use for this org's Delta writes.
     * Returns org-specific key if available, falls back to global platform key.
     *
     * @param credential           Org credentials
     * @param globalEncryptionKey  PLATFORM_GLOBAL_ENCRYPTION_KEY fallback
     * @return KMS key reference appropriate for this cloud
     */
    String resolveEncryptionKey(OrgCredential credential,
                                 String globalEncryptionKey);

    /**
     * Resolve the Delta storage path for this org+sandbox+event_type.
     * Path format is cloud-specific (abfss:// / s3a:// / gs://).
     *
     * @param orgId        Organization identifier
     * @param sandboxId    Sandbox identifier
     * @param sandboxType  Sandbox type (prod, dev, stage, demo, etc.)
     * @param eventType    KV or TIMESERIES
     * @return Full cloud storage path for Delta writes
     */
    String resolveStoragePath(String orgId,
                               String sandboxId,
                               String sandboxType,
                               String eventType);
}

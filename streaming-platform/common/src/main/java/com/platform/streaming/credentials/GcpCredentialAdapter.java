package com.platform.streaming.credentials;

import com.platform.streaming.model.OrgCredential;
import org.apache.spark.sql.SparkSession;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * GCP credential adapter.
 *
 * org_secret format: pipe-delimited HMAC key: {accessId}|{secret}
 *   Example: "GOOG1EXAMPLEACCESSID|exampleHmacSecret"
 *
 * org_encryption_key format: Cloud KMS key resource name.
 *   Example: projects/my-project/locations/us-east1/keyRings/my-ring/cryptoKeys/my-key
 *   If null: use PLATFORM_GLOBAL_ENCRYPTION_KEY (same format).
 *
 * Delta storage path: gs://{org-bucket}/delta/org={orgId}/sandbox={sandboxId}/
 *   sandbox_type={sandboxType}/data_type={eventType}/
 *   Bucket convention: "platform-org-" + orgId (GCS bucket naming rules applied)
 *
 * Encryption: CSEK (Customer-Supplied Encryption Keys) via GCS connector config.
 *   spark.hadoop.fs.gs.encryption.algorithm = AES256
 *   spark.hadoop.fs.gs.encryption.key = {base64-encoded key}
 *   OR CMEK (Customer-Managed Encryption Keys) — configured at bucket level.
 */
public class GcpCredentialAdapter implements CloudCredentialAdapter {

    private static final Logger log = LoggerFactory.getLogger(GcpCredentialAdapter.class);

    @Override
    public void configureStorageAccess(SparkSession spark,
                                        String orgId,
                                        OrgCredential credential) {
        // Parse composite org_secret: accessId|secret
        String[] parts = credential.getOrgSecret().split("\\|", 2);
        if (parts.length != 2) {
            throw new IllegalArgumentException(
                "Invalid org_secret format for GCP org " + orgId +
                ". Expected: accessId|secret");
        }
        String accessId = parts[0];
        String secret   = parts[1];

        // Configure GCS HMAC authentication
        spark.conf().set("google.cloud.auth.service.account.enable", "false");
        spark.conf().set("spark.hadoop.fs.gs.auth.type",             "HMAC");
        spark.conf().set("spark.hadoop.fs.gs.hmac.key.access.id",    accessId);
        spark.conf().set("spark.hadoop.fs.gs.hmac.key.secret",       secret);
        spark.conf().set("spark.hadoop.fs.gs.impl",
            "com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystem");
        spark.conf().set("spark.hadoop.fs.AbstractFileSystem.gs.impl",
            "com.google.cloud.hadoop.fs.gcs.GoogleHadoopFS");

        log.debug("{\"event\":\"gcp_storage_configured\",\"org_id\":\"{}\"}", orgId);
        // accessId and secret intentionally not logged
    }

    @Override
    public String resolveEncryptionKey(OrgCredential credential,
                                        String globalEncryptionKey) {
        if (credential.isHasCustomEncryptionKey()
                && credential.getOrgEncryptionKey() != null) {
            return credential.getOrgEncryptionKey();
        }
        return globalEncryptionKey;
    }

    /**
     * Apply CMEK configuration to Spark session.
     * Called immediately before the Delta write.
     * GCP CMEK key resource name format:
     *   projects/{project}/locations/{location}/keyRings/{ring}/cryptoKeys/{key}
     */
    public void configureEncryption(SparkSession spark, String kmsKeyResourceName) {
        spark.conf().set("spark.hadoop.fs.gs.encryption.algorithm",
            "GOOGSEK"); // Google Supplied Encryption Key
        spark.conf().set("spark.hadoop.fs.gs.kms.key.resource.id",
            kmsKeyResourceName);
    }

    @Override
    public String resolveStoragePath(String orgId,
                                      String sandboxId,
                                      String sandboxType,
                                      String eventType) {
        // GCS bucket names: lowercase, 3-63 chars, no underscores
        String bucket = "platform-org-" + orgId.toLowerCase()
            .replaceAll("[^a-z0-9-]", "-");
        // Trim to max 63 chars
        if (bucket.length() > 63) bucket = bucket.substring(0, 63);

        return String.format(
            "gs://%s/delta/org=%s/sandbox=%s/sandbox_type=%s/data_type=%s",
            bucket, orgId, sandboxId, sandboxType, eventType.toLowerCase()
        );
    }
}

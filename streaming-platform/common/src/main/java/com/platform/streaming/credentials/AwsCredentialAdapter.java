package com.platform.streaming.credentials;

import com.platform.streaming.model.OrgCredential;
import org.apache.spark.sql.SparkSession;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * AWS credential adapter.
 *
 * org_secret format: pipe-delimited composite string: {accessKeyId}|{secretAccessKey}
 *   Example: "AKIAIOSFODNN7EXAMPLE|wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"
 *
 * org_encryption_key format: AWS KMS key ARN.
 *   Example: arn:aws:kms:us-east-1:123456789012:key/mrk-abc123
 *   If null: use PLATFORM_GLOBAL_ENCRYPTION_KEY (same ARN format).
 *
 * Delta storage path: s3a://{org-bucket}/delta/org={orgId}/sandbox={sandboxId}/
 *   sandbox_type={sandboxType}/data_type={eventType}/
 *   Bucket convention: "platform-org-" + orgId
 *
 * Encryption: SSE-KMS applied via Spark Hadoop config per write.
 *   spark.hadoop.fs.s3a.server-side-encryption-algorithm = aws:kms
 *   spark.hadoop.fs.s3a.server-side-encryption.key = {kmsArn}
 */
public class AwsCredentialAdapter implements CloudCredentialAdapter {

    private static final Logger log = LoggerFactory.getLogger(AwsCredentialAdapter.class);

    @Override
    public void configureStorageAccess(SparkSession spark,
                                        String orgId,
                                        OrgCredential credential) {
        // Parse composite org_secret: accessKeyId|secretAccessKey
        String[] parts = credential.getOrgSecret().split("\\|", 2);
        if (parts.length != 2) {
            throw new IllegalArgumentException(
                "Invalid org_secret format for AWS org " + orgId +
                ". Expected: accessKeyId|secretAccessKey");
        }
        String accessKeyId     = parts[0];
        String secretAccessKey = parts[1];

        // Configure S3A connector for this org
        // Note: In Spark 4.0 with per-path credentials, use path-specific config
        spark.conf().set("spark.hadoop.fs.s3a.access.key",             accessKeyId);
        spark.conf().set("spark.hadoop.fs.s3a.secret.key",             secretAccessKey);
        spark.conf().set("spark.hadoop.fs.s3a.endpoint",               "s3.amazonaws.com");
        spark.conf().set("spark.hadoop.fs.s3a.impl",
            "org.apache.hadoop.fs.s3a.S3AFileSystem");
        spark.conf().set("spark.hadoop.fs.s3a.path.style.access",      "false");

        log.debug("{\"event\":\"aws_storage_configured\",\"org_id\":\"{}\"}",  orgId);
        // accessKeyId and secretAccessKey intentionally not logged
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
     * Apply KMS encryption configuration to Spark session.
     * Called immediately before the Delta write, after resolveEncryptionKey().
     */
    public void configureEncryption(SparkSession spark, String kmsKeyArn) {
        spark.conf().set("spark.hadoop.fs.s3a.server-side-encryption-algorithm", "aws:kms");
        spark.conf().set("spark.hadoop.fs.s3a.server-side-encryption.key",       kmsKeyArn);
    }

    @Override
    public String resolveStoragePath(String orgId,
                                      String sandboxId,
                                      String sandboxType,
                                      String eventType) {
        String bucket = "platform-org-" + orgId.toLowerCase()
            .replaceAll("[^a-z0-9-]", "-");
        return String.format(
            "s3a://%s/delta/org=%s/sandbox=%s/sandbox_type=%s/data_type=%s",
            bucket, orgId, sandboxId, sandboxType, eventType.toLowerCase()
        );
    }
}

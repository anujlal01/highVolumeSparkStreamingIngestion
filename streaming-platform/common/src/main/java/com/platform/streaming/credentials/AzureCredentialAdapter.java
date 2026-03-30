package com.platform.streaming.credentials;

import com.platform.streaming.model.OrgCredential;
import org.apache.spark.sql.SparkSession;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Azure credential adapter.
 *
 * org_secret format: ADLS Gen2 storage account access key or SAS token.
 *   The org's storage account name is derived from orgId.
 *   Convention: storage account = "org" + orgId (alphanumeric, max 24 chars).
 *   Example: orgId="acme123" → storageAccount="orgacme123"
 *
 * org_encryption_key format: Azure Key Vault key URI.
 *   Example: https://{vault}.vault.azure.net/keys/{keyName}/{version}
 *   If null: use PLATFORM_GLOBAL_ENCRYPTION_KEY (same format).
 *
 * Delta storage path: abfss://{container}@{storageAccount}.dfs.core.windows.net/
 *   delta/org={orgId}/sandbox={sandboxId}/sandbox_type={sandboxType}/
 *   data_type={eventType}/
 *
 * NOTE on Azure encryption:
 *   Azure Key Vault CMK (Customer Managed Key) is configured at the storage
 *   account level by the provisioning team. It is applied transparently by
 *   Azure Storage — not as a per-write Spark option.
 *   The org_encryption_key is used during storage account provisioning,
 *   not during Spark writes. This adapter does not set an encryption key
 *   on the Delta write call for Azure.
 */
public class AzureCredentialAdapter implements CloudCredentialAdapter {

    private static final Logger log = LoggerFactory.getLogger(AzureCredentialAdapter.class);

    private static final String DELTA_CONTAINER = "delta";

    @Override
    public void configureStorageAccess(SparkSession spark,
                                        String orgId,
                                        OrgCredential credential) {
        String storageAccount = resolveStorageAccount(orgId);
        String orgSecret      = credential.getOrgSecret();

        // Configure ADLS Gen2 access key for this org's storage account
        spark.conf().set(
            "fs.azure.account.key." + storageAccount + ".dfs.core.windows.net",
            orgSecret
        );

        log.debug("{\"event\":\"azure_storage_configured\",\"org_id\":\"{}\"," +
            "\"storage_account\":\"{}\"}", orgId, storageAccount);
        // orgSecret intentionally not logged
    }

    @Override
    public String resolveEncryptionKey(OrgCredential credential,
                                        String globalEncryptionKey) {
        // Azure: CMK is applied at storage account level (transparent to Spark).
        // Return the key URI for audit/reference purposes only.
        // Not passed as a Delta write option.
        if (credential.isHasCustomEncryptionKey()
                && credential.getOrgEncryptionKey() != null) {
            return credential.getOrgEncryptionKey();
        }
        return globalEncryptionKey;
    }

    @Override
    public String resolveStoragePath(String orgId,
                                      String sandboxId,
                                      String sandboxType,
                                      String eventType) {
        String storageAccount = resolveStorageAccount(orgId);
        // abfss://{container}@{account}.dfs.core.windows.net/{path}
        return String.format(
            "abfss://%s@%s.dfs.core.windows.net/delta/org=%s/sandbox=%s/" +
            "sandbox_type=%s/data_type=%s",
            DELTA_CONTAINER, storageAccount,
            orgId, sandboxId, sandboxType, eventType.toLowerCase()
        );
    }

    /**
     * Derive Azure storage account name from org_id.
     * Azure storage accounts: 3-24 lowercase alphanumeric characters.
     * Convention: "org" + first 21 chars of alphanumeric-only orgId.
     */
    private String resolveStorageAccount(String orgId) {
        String clean = orgId.replaceAll("[^a-z0-9]", "").toLowerCase();
        String suffix = clean.length() > 21 ? clean.substring(0, 21) : clean;
        return "org" + suffix;
    }
}

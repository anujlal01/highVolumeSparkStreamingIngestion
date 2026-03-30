package com.platform.streaming.credentials;

/**
 * Factory for CloudCredentialAdapter.
 * This is the ONLY place in the codebase that checks CLUSTER_CLOUD_TYPE.
 * All other code is cloud-agnostic.
 */
public class CloudCredentialAdapterFactory {

    private CloudCredentialAdapterFactory() {}

    /**
     * Create the correct adapter based on CLUSTER_CLOUD_TYPE env property.
     *
     * @param cloudType Value of CLUSTER_CLOUD_TYPE: "azure", "aws", or "gcp"
     * @return Cloud-specific CloudCredentialAdapter implementation
     * @throws IllegalArgumentException if cloudType is unknown
     */
    public static CloudCredentialAdapter create(String cloudType) {
        return switch (cloudType.toLowerCase().trim()) {
            case "azure" -> new AzureCredentialAdapter();
            case "aws"   -> new AwsCredentialAdapter();
            case "gcp"   -> new GcpCredentialAdapter();
            default -> throw new IllegalArgumentException(
                "Unknown CLUSTER_CLOUD_TYPE: '" + cloudType + "'. " +
                "Valid values: azure, aws, gcp");
        };
    }
}

package io.atlas.platform.contracts;

public record ScopedNativeIdentity(String accountId, String region, String resourceScope, String executionId) {
    public ScopedNativeIdentity {
        if (accountId == null || !accountId.matches("[0-9]{12}")
                || region == null || !region.matches("[a-z0-9-]{1,32}")
                || resourceScope == null || !resourceScope.matches("arn:[A-Za-z0-9_./:+@=-]{1,511}")
                || executionId == null || !executionId.matches("[A-Za-z0-9_./:+@=-]{1,256}")) {
            throw new IllegalArgumentException("INVALID_NATIVE_IDENTITY");
        }
    }
}

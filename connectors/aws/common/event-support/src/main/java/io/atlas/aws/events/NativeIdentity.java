package io.atlas.aws.events;

import java.util.Objects;

public record NativeIdentity(String accountId, String region, String resourceScope, String executionId) {
    public NativeIdentity {
        if (!Objects.requireNonNull(accountId).matches("[0-9]{12}")
                || Objects.requireNonNull(region).isBlank()
                || Objects.requireNonNull(resourceScope).isBlank()
                || Objects.requireNonNull(executionId).isBlank()) {
            throw new IllegalArgumentException("Incomplete native identity");
        }
    }

    public boolean matches(NativeIdentity authenticatedEventIdentity) {
        return equals(authenticatedEventIdentity);
    }
}

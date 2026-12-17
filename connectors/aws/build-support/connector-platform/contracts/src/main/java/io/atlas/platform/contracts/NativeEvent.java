package io.atlas.platform.contracts;

import java.util.Objects;

/** Normalized evidence from an authenticated transport. The caller supplies the verified source address. */
public record NativeEvent(String eventId, String tenantId, String jobRunId, String attemptId, String targetRef,
                          int targetVersion, String correlationToken, NativeAdapter.Outcome outcome) {
    public NativeEvent {
        Objects.requireNonNull(outcome);
        if (eventId == null || !eventId.matches("[A-Za-z0-9_.:-]{1,256}")
                || correlationToken == null || !correlationToken.matches("[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12}")
                || tenantId == null || jobRunId == null || attemptId == null || targetRef == null
                || targetVersion < 1 || outcome.kind() != NativeAdapter.OutcomeKind.EVIDENCE) {
            throw new IllegalArgumentException("INVALID_NATIVE_EVENT");
        }
    }
}

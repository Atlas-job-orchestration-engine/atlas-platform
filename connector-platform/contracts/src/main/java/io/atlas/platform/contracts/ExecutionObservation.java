package io.atlas.platform.contracts;

import com.fasterxml.jackson.annotation.JsonInclude;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;

@JsonInclude(JsonInclude.Include.NON_NULL)
public record ExecutionObservation(
        int schemaVersion, String eventId, String eventType, Instant occurredAt,
        String tenantId, String applicationId, String workflowRunId, String nodeId,
        String jobRunId, String attemptId, String connectorType, String targetRef, int targetVersion,
        String workerId, int routeVersion, String correlationId, String causationId,
        String observationKind, String executionStatus,
        @JsonInclude(JsonInclude.Include.ALWAYS) String nativeExecutionId,
        @JsonInclude(JsonInclude.Include.ALWAYS) String nativeStatus,
        Instant observedAt, long observationSequence, Evidence evidence,
        @JsonInclude(JsonInclude.Include.NON_NULL) ScopedNativeIdentity nativeIdentity
) {
    public record Evidence(String source, String reference,
                           @JsonInclude(JsonInclude.Include.NON_EMPTY) Map<String, Object> facts) {
        public Evidence(String source, String reference) {
            this(source, reference, Map.of());
        }

        public Evidence {
            facts = facts == null ? Map.of() : Map.copyOf(facts);
            if (source == null || !source.matches("[A-Z0-9_]{1,64}") || reference == null
                    || !reference.matches("[A-Za-z0-9_.:/+@=-]{1,512}") || facts.size() > 16
                    || facts.entrySet().stream().anyMatch(entry -> !safeFact(entry.getKey(), entry.getValue()))) {
                throw new IllegalArgumentException("INVALID_EVIDENCE");
            }
        }

        private static boolean safeFact(String key, Object value) {
            return key.matches("[A-Za-z][A-Za-z0-9_]{0,47}") && (value instanceof Boolean
                    || value instanceof Number number && Double.isFinite(number.doubleValue())
                    || value instanceof String text && text.matches("[A-Za-z0-9_.:/+@=-]{1,128}"));
        }
    }

    public ExecutionObservation(int schemaVersion, String eventId, String eventType, Instant occurredAt,
            String tenantId, String applicationId, String workflowRunId, String nodeId, String jobRunId,
            String attemptId, String connectorType, String targetRef, int targetVersion, String workerId,
            int routeVersion, String correlationId, String causationId, String observationKind,
            String executionStatus, String nativeExecutionId, String nativeStatus, Instant observedAt,
            long observationSequence, Evidence evidence) {
        this(schemaVersion, eventId, eventType, occurredAt, tenantId, applicationId, workflowRunId, nodeId,
                jobRunId, attemptId, connectorType, targetRef, targetVersion, workerId, routeVersion,
                correlationId, causationId, observationKind, executionStatus, nativeExecutionId, nativeStatus,
                observedAt, observationSequence, evidence, null);
    }

    public static ExecutionObservation from(ExecutionCommand command, Instant now, long sequence,
            String kind, String status, String nativeId, String nativeStatus, Evidence evidence) {
        return from(command, now, sequence, kind, status, nativeId, nativeStatus, evidence, null);
    }

    public static ExecutionObservation from(ExecutionCommand command, Instant now, long sequence,
            String kind, String status, String nativeId, String nativeStatus, Evidence evidence,
            ScopedNativeIdentity identity) {
        return new ExecutionObservation(1, UUID.randomUUID().toString(), "EXECUTION_OBSERVED", now,
                command.tenantId(), command.applicationId(), command.workflowRunId(), command.nodeId(),
                command.jobRunId(), command.attemptId(), command.connectorType(), command.targetRef(),
                command.targetVersion(), command.route().workerId(), command.route().routeVersion(),
                command.correlationId(), command.eventId(), kind, status, nativeId, nativeStatus,
                now, sequence, evidence, identity);
    }
}

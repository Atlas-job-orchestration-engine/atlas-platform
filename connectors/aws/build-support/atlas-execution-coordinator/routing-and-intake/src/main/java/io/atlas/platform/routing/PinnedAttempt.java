package io.atlas.platform.routing;

import io.atlas.platform.contracts.ExecutionCommand;
import io.atlas.platform.contracts.ExecutionObservation;
import io.atlas.platform.contracts.WorkerRoute;
import java.util.Objects;

public record PinnedAttempt(ExecutionCommand request, WorkerRoute route) {
    public PinnedAttempt {
        if (!request.requestsExecution()) {
            throw new IllegalArgumentException("Only an authorized request creates a route binding");
        }
        request.validate(route, request.key());
    }

    public String commandDestination(ExecutionCommand command) {
        command.validate(route, request.key());
        if (!request.attemptBinding().equals(command.attemptBinding())
                || (command.idempotencyKey() != null && !request.idempotencyKey().equals(command.idempotencyKey()))) {
            throw new IllegalArgumentException("Command does not match pinned attempt");
        }
        return route.commandTopic();
    }

    public boolean matchesObservation(String topic, String key, ExecutionObservation observation) {
        return route.observationTopic().equals(topic)
                && request.key().equals(key)
                && observation.schemaVersion() == 1
                && "EXECUTION_OBSERVED".equals(observation.eventType())
                && Objects.equals(request.tenantId(), observation.tenantId())
                && Objects.equals(request.applicationId(), observation.applicationId())
                && Objects.equals(request.workflowRunId(), observation.workflowRunId())
                && Objects.equals(request.nodeId(), observation.nodeId())
                && Objects.equals(request.jobRunId(), observation.jobRunId())
                && Objects.equals(request.attemptId(), observation.attemptId())
                && Objects.equals(request.connectorType(), observation.connectorType())
                && Objects.equals(route.workerId(), observation.workerId())
                && observation.routeVersion() == route.routeVersion()
                && request.targetRef().equals(observation.targetRef())
                && request.targetVersion() == observation.targetVersion();
    }
}

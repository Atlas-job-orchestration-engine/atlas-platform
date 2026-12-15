package io.atlas.aws.ecs;

import com.fasterxml.jackson.databind.JsonNode;
import io.atlas.aws.auth.AwsTargetClients.CredentialUnavailable;
import io.atlas.platform.contracts.*;
import io.atlas.platform.contracts.ExecutionObservation.Evidence;
import io.atlas.platform.contracts.NativeExecutionAdapter.Disposition;
import io.atlas.platform.contracts.NativeObservationAdapter.Status;
import java.time.Instant;
import java.util.HashMap;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.function.Function;
import software.amazon.awssdk.core.exception.SdkException;
import software.amazon.awssdk.services.ecs.EcsClient;
import software.amazon.awssdk.services.ecs.model.*;

import static io.atlas.aws.ecs.EcsTarget.check;

final class EcsAdapter implements NativeAdapter<EcsTarget>, NativeEventDecoder {
    private final Function<AuthorizedTarget, EcsClient> clients;

    EcsAdapter(Function<AuthorizedTarget, EcsClient> clients) {
        this.clients = clients;
    }

    @Override
    public void validateTarget(AuthorizedTarget target) {
        EcsTarget.parse(target);
    }

    @Override
    public EcsTarget parameters(AuthorizedTarget target, JsonNode parameters) {
        check(parameters != null && parameters.isObject() && parameters.isEmpty());
        return EcsTarget.parse(target);
    }

    private EcsTarget binding(Attempt<EcsTarget> attempt) {
        var command = attempt.command();
        command.validate(WorkerRoute.aws("ecs", "ECS_RUN_TASK"), command.key());
        check(command.requestsExecution() && attempt.target().authorizes(command));
        check(UUID.fromString(attempt.correlationToken()).toString().equals(attempt.correlationToken()));
        var config = parameters(attempt.target(), command.parameters());
        check(config.equals(attempt.parameters()));
        return config;
    }

    private String group(Attempt<EcsTarget> attempt) {
        return attempt.command().jobRunId() + ":" + attempt.command().attemptId();
    }

    @Override
    public Receipt submit(Attempt<EcsTarget> attempt) {
        var config = binding(attempt);
        Instant now = Instant.now();
        if (attempt.identity() != null || !"PENDING".equals(attempt.state()) || attempt.dispatchedAt() == null
                || attempt.dispatchedAt().isAfter(now) || attempt.dispatchedAt().plusSeconds(1800).isBefore(now)) {
            return error(Disposition.UNCERTAIN, "RECONCILE_REQUIRED");
        }
        if (!now.isBefore(attempt.command().submissionDeadlineAt()) || group(attempt).length() > 255) {
            return error(Disposition.REJECTED, "INVALID_DISPATCH");
        }
        var request = RunTaskRequest.builder().cluster(config.cluster()).taskDefinition(config.definition())
                .launchType(LaunchType.FARGATE).count(1).group(group(attempt))
                .startedBy(attempt.correlationToken()).clientToken(ContractJson.digest(attempt.correlationToken()))
                .networkConfiguration(network -> network.awsvpcConfiguration(vpc -> vpc.subnets(config.subnets())
                        .securityGroups(config.securityGroups()).assignPublicIp(AssignPublicIp.DISABLED))).build();
        try (var client = clients.apply(attempt.target())) {
            var response = client.runTask(request);
            if (!response.failures().isEmpty()) {
                return error(response.tasks().isEmpty() ? Disposition.REJECTED : Disposition.UNCERTAIN,
                        "RUN_TASK_FAILURES");
            }
            if (response.tasks().size() != 1) return error(Disposition.UNCERTAIN, "MISSING_SINGLE_TASK");
            Task task = response.tasks().getFirst();
            if (!config.matches(task.taskArn()) || !config.cluster().equals(task.clusterArn())
                    || task.taskDefinitionArn() != null && !config.definition().equals(task.taskDefinitionArn())
                    || task.startedBy() != null && !attempt.correlationToken().equals(task.startedBy())
                    || task.group() != null && !group(attempt).equals(task.group())) {
                return error(Disposition.UNCERTAIN, "UNBOUND_TASK");
            }
            var identity = identity(attempt.target(), task.taskArn());
            return new Receipt(Disposition.ACKNOWLEDGED, identity, "SUBMITTED",
                    new Evidence("ECS_RUN_TASK", task.taskArn()), null);
        } catch (CredentialUnavailable denied) {
            return error(Disposition.REJECTED, "CREDENTIAL_UNAVAILABLE");
        } catch (EcsException service) {
            String code = service.awsErrorDetails() == null ? "" : service.awsErrorDetails().errorCode();
            if (service.statusCode() == 403 || "AccessDeniedException".equals(code)) {
                return error(Disposition.REJECTED, "ACCESS_DENIED");
            }
            if (service.statusCode() == 429 || service.isThrottlingException()) {
                return error(Disposition.REJECTED, "THROTTLED");
            }
            if (service instanceof InvalidParameterException || service instanceof ClusterNotFoundException) {
                return error(Disposition.REJECTED, "INVALID_TARGET");
            }
            return error(Disposition.UNCERTAIN, "SERVICE_ERROR");
        } catch (SdkException transport) {
            return error(Disposition.UNCERTAIN, "TRANSPORT_ERROR");
        }
    }

    private Receipt error(Disposition disposition, String reason) {
        return new Receipt(disposition, null, reason, new Evidence("ECS_RUN_TASK", reason), null);
    }

    private ScopedNativeIdentity identity(AuthorizedTarget target, String arn) {
        return new ScopedNativeIdentity(target.accountId(), target.region(), target.resourceArn(), arn);
    }

    @Override
    public Outcome observe(Attempt<EcsTarget> attempt) {
        return lookup(attempt, false);
    }

    @Override
    public Outcome reconcile(Attempt<EcsTarget> attempt) {
        return lookup(attempt, false);
    }

    @Override
    public Outcome cancel(Attempt<EcsTarget> attempt) {
        return lookup(attempt, true);
    }

    private Outcome lookup(Attempt<EcsTarget> attempt, boolean cancel) {
        var config = binding(attempt);
        var id = attempt.identity();
        if (id != null && (!attempt.target().contains(id) || !config.matches(id.executionId()))) {
            return Outcome.unavailable();
        }
        try (var client = clients.apply(attempt.target())) {
            String arn;
            if (id == null) {
                if (cancel) return Outcome.unavailable();
                var list = client.listTasks(ListTasksRequest.builder().cluster(config.cluster())
                        .startedBy(attempt.correlationToken()).build());
                if (list.nextToken() != null || list.taskArns().size() != 1) return Outcome.unavailable();
                arn = list.taskArns().getFirst();
                if (!config.matches(arn)) return Outcome.unavailable();
            } else {
                arn = id.executionId();
            }
            var response = client.describeTasks(DescribeTasksRequest.builder().cluster(config.cluster()).tasks(arn).build());
            if (!response.failures().isEmpty() || response.tasks().size() != 1) return Outcome.unavailable();
            Task task = response.tasks().getFirst();
            if (!arn.equals(task.taskArn()) || !config.cluster().equals(task.clusterArn())
                    || !config.definition().equals(task.taskDefinitionArn())
                    || !attempt.correlationToken().equals(task.startedBy()) || !group(attempt).equals(task.group())) {
                return Outcome.unavailable();
            }
            if (cancel && !"STOPPED".equals(task.lastStatus())) {
                client.stopTask(StopTaskRequest.builder().cluster(config.cluster()).task(arn)
                        .reason("Atlas authorized cancellation").build());
                return Outcome.noChange();
            }
            return map(config, identity(attempt.target(), arn), task, "ECS_DESCRIBE_TASKS");
        } catch (SdkException | CredentialUnavailable unavailable) {
            return Outcome.unavailable();
        }
    }

    private Outcome map(EcsTarget config, ScopedNativeIdentity id, Task task, String source) {
        String state = task.lastStatus();
        if ("RUNNING".equals(state)) {
            return new Outcome(OutcomeKind.EVIDENCE, Status.RUNNING, id, state, new Evidence(source, id.executionId()));
        }
        if (state == null) return Outcome.unavailable();
        if (Set.of("PROVISIONING", "PENDING", "ACTIVATING", "DEACTIVATING", "STOPPING", "DEPROVISIONING").contains(state)) {
            return Outcome.noChange();
        }
        if (!"STOPPED".equals(state)) return Outcome.unavailable();
        var facts = new HashMap<String, Object>();
        boolean failed = false;
        for (int index = 0; index < config.required().size(); index++) {
            String name = config.required().get(index);
            var matches = task.containers().stream().filter(container -> name.equals(container.name())).toList();
            if (matches.size() != 1 || matches.getFirst().exitCode() == null) continue;
            int code = matches.getFirst().exitCode();
            facts.put("exit" + index, code);
            failed |= code != 0;
        }
        String stop = task.stopCodeAsString();
        Status status;
        if ("UserInitiated".equals(stop)) {
            status = Status.CANCELLED;
        } else if (failed || stop != null && Set.of("TaskFailedToStart", "SpotInterruption",
                "TerminationNotice", "ServiceSchedulerInitiated").contains(stop)) {
            status = Status.FAILED;
        } else if ("EssentialContainerExited".equals(stop) && facts.size() == config.required().size()) {
            status = Status.SUCCEEDED;
        } else {
            return Outcome.unavailable();
        }
        if (task.stopCode() != null && task.stopCode() != TaskStopCode.UNKNOWN_TO_SDK_VERSION) {
            facts.put("stopCode", stop);
        }
        return new Outcome(OutcomeKind.EVIDENCE, status, id, state, new Evidence(source, id.executionId(), facts));
    }

    @Override
    public Optional<String> source(AuthorizedTarget target) {
        return Optional.ofNullable(EcsTarget.parse(target).queue());
    }

    @Override
    public NativeEvent decode(AuthorizedTarget target, JsonNode payload) {
        var config = EcsTarget.parse(target);
        check(config.queue() != null && "aws.ecs".equals(payload.path("source").textValue())
                && "ECS Task State Change".equals(payload.path("detail-type").textValue())
                && target.accountId().equals(payload.path("account").textValue())
                && target.region().equals(payload.path("region").textValue()));
        var detail = payload.path("detail");
        String arn = detail.path("taskArn").textValue();
        check(config.matches(arn) && config.cluster().equals(detail.path("clusterArn").textValue())
                && config.definition().equals(detail.path("taskDefinitionArn").textValue()));
        String[] parts = detail.path("group").asText("").split(":", -1);
        check(parts.length == 2 && detail.path("containers").isArray());
        var task = Task.builder().taskArn(arn).lastStatus(detail.path("lastStatus").textValue())
                .stopCode(detail.path("stopCode").textValue());
        var containers = new java.util.ArrayList<Container>();
        for (var item : detail.path("containers")) {
            var code = item.path("exitCode");
            check(code.isMissingNode() || code.isIntegralNumber() && code.canConvertToInt());
            containers.add(Container.builder().name(item.path("name").textValue())
                    .exitCode(code.isMissingNode() ? null : code.intValue()).build());
        }
        var outcome = map(config, identity(target, arn), task.containers(containers).build(), "ECS_EVENT");
        return new NativeEvent(payload.path("id").textValue(), target.tenantId(), parts[0], parts[1],
                target.targetRef(), target.targetVersion(), detail.path("startedBy").textValue(), outcome);
    }
}

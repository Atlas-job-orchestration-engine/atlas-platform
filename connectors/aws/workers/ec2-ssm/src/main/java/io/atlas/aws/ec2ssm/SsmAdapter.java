package io.atlas.aws.ec2ssm;

import com.fasterxml.jackson.databind.JsonNode;
import io.atlas.aws.auth.AwsTargetClients.CredentialUnavailable;
import io.atlas.aws.events.EventBridgeDecoder;
import io.atlas.aws.events.SqsEventPoller;
import io.atlas.platform.runtime.NativeEventLookup;
import io.atlas.platform.contracts.AuthorizedTarget;
import io.atlas.platform.contracts.ExecutionObservation.Evidence;
import io.atlas.platform.contracts.NativeAdapter;
import io.atlas.platform.contracts.NativeExecutionAdapter.Disposition;
import io.atlas.platform.contracts.NativeObservationAdapter.Status;
import io.atlas.platform.contracts.ScopedNativeIdentity;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.BiFunction;
import software.amazon.awssdk.core.exception.SdkException;
import software.amazon.awssdk.services.ssm.SsmClient;
import software.amazon.awssdk.services.ssm.model.InvocationDoesNotExistException;
import software.amazon.awssdk.services.ssm.model.SendCommandRequest;
import software.amazon.awssdk.services.ssm.model.SsmException;

/** Single approved, immutable smoke command. No command text comes from the registry or Kafka. */
public final class SsmAdapter implements NativeAdapter<SsmAdapter.Parameters>, EventBridgeDecoder.Mapping {
    public record Parameters() {}

    private static final String ID = "[a-f0-9]{8}-(?:[a-f0-9]{4}-){3}[a-f0-9]{12}";
    private static final String DOCUMENT = "AWS-RunShellScript";
    private static final String VERSION = "1";
    private static final String PLUGIN = "aws:runShellScript";
    private static final Set<String> DENIALS = Set.of("AccessDenied", "AccessDeniedException", "InvalidDocument",
            "InvalidDocumentVersion", "InvalidInstanceId", "InvalidParameters", "ValidationException",
            "UnsupportedPlatformType", "UnrecognizedClientException", "ExpiredTokenException");
    private final BiFunction<AuthorizedTarget, String, SsmClient> clients;

    public SsmAdapter(BiFunction<AuthorizedTarget, String, SsmClient> clients) {
        this.clients = clients;
    }

    @Override
    public void validateTarget(AuthorizedTarget t) {
        SqsEventPoller.validateQueue(t, t.configuration().path("eventQueueArn").asText(""));
        var config = t.configuration();
        String prefix = "arn:" + t.partition() + ":ec2:" + t.region() + ":" + t.accountId() + ":instance/";
        if (!"aws-ec2-ssm".equals(t.workerId()) || !"EC2_SSM_COMMAND".equals(t.jobType()) || t.routeVersion() != 1
                || !t.resourceArn().matches(prefix + "i-([0-9a-f]{8}|[0-9a-f]{17})") || config.size() != 5
                || !DOCUMENT.equals(config.path("documentName").textValue())
                || !VERSION.equals(config.path("documentVersion").textValue())
                || !PLUGIN.equals(config.path("pluginName").textValue())
                || !"sleep-15".equals(config.path("template").textValue())) {
            throw new IllegalArgumentException("INVALID_SINGLE_NODE_DOCUMENT_BINDING");
        }
    }

    @Override
    public Parameters parameters(AuthorizedTarget t, JsonNode parameters) {
        if (parameters == null || !parameters.isObject() || !parameters.isEmpty()) {
            throw new IllegalArgumentException("SSM_PARAMETERS_FORBIDDEN");
        }
        return new Parameters();
    }

    private static String node(AuthorizedTarget t) {
        return t.resourceArn().substring(t.resourceArn().lastIndexOf('/') + 1);
    }

    static String policy(AuthorizedTarget t, boolean send, boolean cancel) {
        String actions = cancel ? "\"ssm:GetCommandInvocation\",\"ssm:CancelCommand\"" : "\"ssm:GetCommandInvocation\"";
        String statement = send ? """
                {"Effect":"Allow","Action":"ssm:SendCommand","Resource":["%s","arn:%s:ssm:%s::document/%s"]}
                """.formatted(t.resourceArn(), t.partition(), t.region(), DOCUMENT) : """
                {"Effect":"Allow","Action":[%s],"Resource":"*","Condition":{"StringEquals":{"aws:RequestedRegion":"%s"}}}
                """.formatted(actions, t.region());
        return "{\"Version\":\"2012-10-17\",\"Statement\":[" + statement + "]}";
    }

    @Override
    public Receipt submit(Attempt<Parameters> a) {
        var t = a.target();
        validateTarget(t);
        if (a.identity() != null || !"PENDING".equals(a.state()) || !t.authorizes(a.command())
                || !a.command().requestsExecution() || !a.correlationToken().matches(ID)) {
            return failure(Disposition.UNCERTAIN, "INVALID_DISPATCH_BINDING");
        }
        parameters(t, a.command().parameters());
        String instance = node(t);
        var request = SendCommandRequest.builder().documentName(DOCUMENT).documentVersion(VERSION)
                .instanceIds(instance).comment("atlas-" + a.correlationToken()).timeoutSeconds(60)
                .parameters(Map.of("commands", List.of("sleep 15"), "executionTimeout", List.of("60"))).build();
        try (var client = clients.apply(t, policy(t, true, false))) {
            if (!Instant.now().isBefore(a.command().submissionDeadlineAt())) {
                return failure(Disposition.REJECTED, "DEADLINE_EXPIRED");
            }
            var command = client.sendCommand(request).command();
            if (command == null || command.commandId() == null || !command.commandId().matches(ID)
                    || !DOCUMENT.equals(command.documentName()) || !VERSION.equals(command.documentVersion())
                    || !request.comment().equals(command.comment()) || !List.of(instance).equals(command.instanceIds())
                    || !command.targets().isEmpty()) return failure(Disposition.UNCERTAIN, "INVALID_COMMAND_RECEIPT");
            var identity = new ScopedNativeIdentity(t.accountId(), t.region(), t.resourceArn(), command.commandId());
            return new Receipt(Disposition.ACKNOWLEDGED, identity, "ACCEPTED",
                    new Evidence("AWS_SSM_SEND_COMMAND", command.commandId(),
                            Map.of("documentVersion", VERSION, "plugin", PLUGIN)), null);
        } catch (CredentialUnavailable unavailable) {
            return failure(Disposition.REJECTED, "TARGET_CREDENTIAL_UNAVAILABLE");
        } catch (SdkException error) {
            if (error instanceof SsmException aws && aws.statusCode() >= 400 && aws.statusCode() < 500
                    && aws.awsErrorDetails() != null && DENIALS.contains(String.valueOf(aws.awsErrorDetails().errorCode()))) {
                return failure(Disposition.REJECTED, aws.awsErrorDetails().errorCode());
            }
            return failure(Disposition.UNCERTAIN, "SEND_COMMAND_UNCONFIRMED");
        }
    }

    private Receipt failure(Disposition disposition, String code) {
        return new Receipt(disposition, null, code, new Evidence("AWS_SSM_SEND_COMMAND", code), null);
    }

    @Override
    public String executionId(AuthorizedTarget t, JsonNode detail) {
        if (!node(t).equals(detail.path("instance-id").textValue())
                || !DOCUMENT.equals(detail.path("document-name").textValue())) {
            throw new IllegalArgumentException("SSM_EVENT_TARGET_MISMATCH");
        }
        return detail.path("command-id").textValue();
    }

    @Override
    public Outcome outcome(NativeEventLookup.Binding binding, JsonNode detail, String eventId, Instant time) {
        String state = detail.path("status").asText();
        if ("Canceled".equals(state)) state = "Cancelled";
        var facts = new java.util.HashMap<String, Object>();
        facts.put("eventTimeMs", time.toEpochMilli());
        facts.put("documentVersion", VERSION);
        Status status = Status.RUNNING;
        if (!"InProgress".equals(state)) {
            if (!Set.of("Success", "Failed", "TimedOut", "Cancelled").contains(state)) {
                throw new IllegalArgumentException("INVALID_SSM_EVENT_STATUS");
            }
            // Invocation events omit plugin evidence. Read it only on a terminal notification.
            var attempt = new Attempt<>(binding.command(), binding.target(), new Parameters(), binding.token(),
                    time, binding.identity(), "RUNNING");
            var verified = lookup(attempt, false);
            if (!verified.isTerminal()) throw new EventBridgeDecoder.RetryDelivery();
            if (!state.equals(verified.nativeStatus())) {
                throw new IllegalArgumentException("SSM_EVENT_RESULT_MISMATCH");
            }
            status = verified.status();
            facts.putAll(verified.evidence().facts());
        }
        return new Outcome(OutcomeKind.EVIDENCE, status, binding.identity(), state,
                new Evidence("AWS_SSM_EVENTBRIDGE", eventId, facts));
    }

    @Override public boolean eventDriven() { return true; }
    @Override public Outcome observe(Attempt<Parameters> a) { return Outcome.noChange(); }
    @Override public Outcome reconcile(Attempt<Parameters> a) { return lookup(a, false); }
    @Override public Outcome cancel(Attempt<Parameters> a) { return lookup(a, true); }

    private Outcome lookup(Attempt<Parameters> a, boolean cancel) {
        var t = a.target();
        if (!t.authorizes(a.command()) || !t.contains(a.identity()) || !a.identity().executionId().matches(ID)) {
            return Outcome.unavailable();
        }
        String id = a.identity().executionId();
        String instance = node(t);
        try (var client = clients.apply(t, policy(t, false, cancel))) {
            // This document has a single plugin. Validate the returned plugin instead of guessing a step name.
            var invocation = client.getCommandInvocation(r -> r.commandId(id).instanceId(instance));
            if (!id.equals(invocation.commandId()) || !instance.equals(invocation.instanceId())
                    || !DOCUMENT.equals(invocation.documentName()) || !VERSION.equals(invocation.documentVersion())
                    || !PLUGIN.equals(invocation.pluginName()) || invocation.statusAsString() == null) {
                return Outcome.unavailable();
            }
            String state = invocation.statusAsString();
            if (cancel && Set.of("Pending", "Delayed", "InProgress").contains(state)) {
                client.cancelCommand(r -> r.commandId(id).instanceIds(instance));
                return Outcome.noChange();
            }
            if (Set.of("Pending", "Delayed", "Cancelling").contains(state)) return Outcome.noChange();
            Integer code = invocation.responseCode();
            Status status = switch (state) {
                case "InProgress" -> Status.RUNNING;
                case "Success" -> Integer.valueOf(0).equals(code) ? Status.SUCCEEDED : null;
                case "Failed" -> Status.FAILED;
                case "Cancelled" -> Status.CANCELLED;
                case "TimedOut" -> Status.TIMED_OUT;
                default -> null;
            };
            if (status == null) return Outcome.unavailable();
            var facts = new java.util.HashMap<String, Object>();
            facts.put("documentVersion", VERSION);
            facts.put("plugin", PLUGIN);
            if (code != null && code != -1) facts.put("responseCode", code);
            return new Outcome(OutcomeKind.EVIDENCE, status, a.identity(), state,
                    new Evidence("AWS_SSM_GET_COMMAND_INVOCATION", id, facts));
        } catch (InvocationDoesNotExistException notVisible) {
            return !cancel && a.dispatchedAt() != null && Instant.now().isBefore(a.dispatchedAt().plusSeconds(60))
                    ? Outcome.noChange() : Outcome.unavailable();
        } catch (SdkException | CredentialUnavailable unavailable) {
            return Outcome.unavailable();
        }
    }
}

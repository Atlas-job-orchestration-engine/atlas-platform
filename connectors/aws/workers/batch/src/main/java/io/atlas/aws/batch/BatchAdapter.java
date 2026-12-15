package io.atlas.aws.batch;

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
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.function.BiFunction;
import software.amazon.awssdk.core.exception.SdkException;
import software.amazon.awssdk.services.batch.BatchClient;
import software.amazon.awssdk.services.batch.model.BatchException;
import software.amazon.awssdk.services.batch.model.JobDetail;
import software.amazon.awssdk.services.batch.model.SubmitJobRequest;

public final class BatchAdapter implements NativeAdapter<BatchAdapter.Parameters>, EventBridgeDecoder.Mapping {
    public record Parameters() {}

    private static final String ID = "[a-f0-9]{8}-(?:[a-f0-9]{4}-){3}[a-f0-9]{12}";
    private static final String STOP = "ATLAS_AUTHORIZED_STOP";
    private static final Set<String> QUEUED = Set.of("SUBMITTED", "PENDING", "RUNNABLE");
    private static final Set<String> DENIALS = Set.of("AccessDeniedException", "AccessDenied",
            "ClientException", "ValidationException", "UnrecognizedClientException", "ExpiredTokenException");
    private final BiFunction<AuthorizedTarget, String, BatchClient> clients;

    public BatchAdapter(BiFunction<AuthorizedTarget, String, BatchClient> clients) {
        this.clients = clients;
    }

    private static String prefix(AuthorizedTarget t) {
        return "arn:" + t.partition() + ":batch:" + t.region() + ":" + t.accountId() + ":";
    }

    private static String definition(AuthorizedTarget t) {
        return t.configuration().path("jobDefinitionArn").asText();
    }

    private static String environment(AuthorizedTarget t) {
        return t.configuration().path("computeEnvironmentArn").asText();
    }

    @Override
    public void validateTarget(AuthorizedTarget t) {
        SqsEventPoller.validateQueue(t, t.configuration().path("eventQueueArn").asText(""));
        var name = "[A-Za-z0-9_][A-Za-z0-9_-]{0,127}";
        if (!"aws-batch".equals(t.workerId()) || !"AWS_BATCH_JOB".equals(t.jobType()) || t.routeVersion() != 1
                || t.configuration().size() != 3
                || !t.resourceArn().matches(prefix(t) + "job-queue/" + name)
                || !definition(t).matches(prefix(t) + "job-definition/" + name + ":[1-9][0-9]{0,8}")
                || !environment(t).matches(prefix(t) + "compute-environment/" + name)) {
            throw new IllegalArgumentException("INVALID_EC2_BATCH_BINDING");
        }
    }

    @Override
    public Parameters parameters(AuthorizedTarget target, JsonNode parameters) {
        if (parameters == null || !parameters.isObject() || !parameters.isEmpty()) {
            throw new IllegalArgumentException("BATCH_OVERRIDES_FORBIDDEN");
        }
        return new Parameters();
    }

    // Never give a submitting session stop privileges. Controls are narrowed to the persisted job ARN.
    static String policy(AuthorizedTarget t, String jobId, boolean control) {
        String actions = jobId == null ? """
                {"Effect":"Allow","Action":["batch:DescribeJobQueues","batch:DescribeComputeEnvironments"],"Resource":"*"},
                {"Effect":"Allow","Action":"batch:SubmitJob","Resource":["%s","%s","%sjob/*"]}
                """.formatted(t.resourceArn(), definition(t), prefix(t)) :
                """
                {"Effect":"Allow","Action":"batch:DescribeJobs","Resource":"*"}
                """ + (control ? """
                ,{"Effect":"Allow","Action":["batch:CancelJob","batch:TerminateJob"],"Resource":"%sjob/%s"}
                """.formatted(prefix(t), jobId) : "");
        return "{\"Version\":\"2012-10-17\",\"Statement\":[" + actions + "]}";
    }

    private boolean ec2Queue(BatchClient client, AuthorizedTarget t) {
        var queues = client.describeJobQueues(r -> r.jobQueues(t.resourceArn())).jobQueues();
        if (queues.size() != 1) return false;
        var queue = queues.getFirst();
        if (!t.resourceArn().equals(queue.jobQueueArn()) || !"ENABLED".equals(queue.stateAsString())
                || !"VALID".equals(queue.statusAsString()) || queue.computeEnvironmentOrder().size() != 1
                || !environment(t).equals(queue.computeEnvironmentOrder().getFirst().computeEnvironment())) return false;
        var environments = client.describeComputeEnvironments(r -> r.computeEnvironments(environment(t)))
                .computeEnvironments();
        if (environments.size() != 1) return false;
        var env = environments.getFirst();
        return environment(t).equals(env.computeEnvironmentArn()) && "ENABLED".equals(env.stateAsString())
                && "VALID".equals(env.statusAsString()) && env.computeResources() != null
                && "EC2".equals(env.computeResources().typeAsString());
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
        var request = SubmitJobRequest.builder().jobName("atlas-" + a.correlationToken())
                .jobDefinition(definition(t)).jobQueue(t.resourceArn()).build();
        boolean sent = false;
        try (var client = clients.apply(t, policy(t, null, false))) {
            if (!ec2Queue(client, t)) return failure(Disposition.REJECTED, "EC2_QUEUE_NOT_VERIFIED");
            if (!Instant.now().isBefore(a.command().submissionDeadlineAt())) {
                return failure(Disposition.REJECTED, "DEADLINE_EXPIRED");
            }
            sent = true;
            var result = client.submitJob(request);
            String id = result.jobId();
            if (id == null || !id.matches(ID) || !request.jobName().equals(result.jobName())
                    || !(prefix(t) + "job/" + id).equals(result.jobArn())) {
                return failure(Disposition.UNCERTAIN, "INVALID_BATCH_RECEIPT");
            }
            var identity = new ScopedNativeIdentity(t.accountId(), t.region(), t.resourceArn(), id);
            return new Receipt(Disposition.ACKNOWLEDGED, identity, "SUBMITTED",
                    new Evidence("AWS_BATCH_SUBMIT_JOB", id, Map.of("computeType", "EC2",
                            "definitionRevision", definition(t).substring(definition(t).lastIndexOf(':') + 1))), null);
        } catch (CredentialUnavailable unavailable) {
            return failure(Disposition.REJECTED, "TARGET_CREDENTIAL_UNAVAILABLE");
        } catch (SdkException error) {
            if (error instanceof BatchException aws && aws.statusCode() >= 400 && aws.statusCode() < 500
                    && aws.awsErrorDetails() != null && DENIALS.contains(String.valueOf(aws.awsErrorDetails().errorCode()))) {
                return failure(Disposition.REJECTED, aws.awsErrorDetails().errorCode());
            }
            return sent ? failure(Disposition.UNCERTAIN, "SUBMIT_JOB_UNCONFIRMED")
                    : failure(Disposition.REJECTED, "QUEUE_CHECK_UNAVAILABLE");
        }
    }

    private Receipt failure(Disposition disposition, String code) {
        return new Receipt(disposition, null, code, new Evidence("AWS_BATCH_SUBMIT_JOB", code), null);
    }

    @Override
    public String executionId(AuthorizedTarget t, JsonNode detail) {
        String id = detail.path("jobId").textValue();
        if (!t.resourceArn().equals(detail.path("jobQueue").textValue())
                || !definition(t).equals(detail.path("jobDefinition").textValue())
                || !(prefix(t) + "job/" + id).equals(detail.path("jobArn").textValue())) {
            throw new IllegalArgumentException("BATCH_EVENT_TARGET_MISMATCH");
        }
        return id;
    }

    @Override
    public Outcome outcome(NativeEventLookup.Binding binding, JsonNode detail, String eventId, Instant time) {
        if (!("atlas-" + binding.token()).equals(detail.path("jobName").textValue())) {
            throw new IllegalArgumentException("BATCH_EVENT_TOKEN_MISMATCH");
        }
        String state = detail.path("status").asText();
        boolean stopped = STOP.equals(detail.path("statusReason").textValue());
        Status status = switch (state) {
            case "RUNNING" -> Status.RUNNING;
            case "SUCCEEDED" -> Status.SUCCEEDED;
            case "FAILED" -> stopped ? Status.CANCELLED : Status.FAILED;
            default -> throw new IllegalArgumentException("INVALID_BATCH_EVENT_STATUS");
        };
        var facts = new HashMap<String, Object>();
        facts.put("eventTimeMs", time.toEpochMilli());
        var attempts = detail.path("attempts");
        if (attempts.isArray()) {
            facts.put("nativeAttempts", attempts.size());
            for (int i = 0; i < Math.min(10, attempts.size()); i++) {
                var code = attempts.get(i).at("/container/exitCode");
                if (code.isIntegralNumber()) facts.put("exit" + (i + 1), code.intValue());
            }
        }
        var exit = detail.at("/container/exitCode");
        if (exit.isIntegralNumber()) facts.put("exitCode", exit.intValue());
        if (stopped) facts.put("authorizedStop", true);
        for (String field : Set.of("startedAt", "stoppedAt")) {
            if (detail.path(field).isIntegralNumber() && detail.path(field).longValue() > 0) {
                facts.put(field + "Ms", detail.path(field).longValue());
            }
        }
        return new Outcome(OutcomeKind.EVIDENCE, status, binding.identity(), state,
                new Evidence("AWS_BATCH_EVENTBRIDGE", eventId, facts));
    }

    @Override public boolean eventDriven() { return true; }
    @Override public Outcome observe(Attempt<Parameters> a) { return Outcome.noChange(); }
    @Override public Outcome reconcile(Attempt<Parameters> a) { return lookup(a, false); }
    @Override public Outcome cancel(Attempt<Parameters> a) { return lookup(a, true); }

    private Outcome lookup(Attempt<Parameters> a, boolean stop) {
        var t = a.target();
        if (!t.authorizes(a.command()) || !t.contains(a.identity()) || !a.identity().executionId().matches(ID)) {
            // A job name is not unique. Never search by name or replay a lost SubmitJob.
            return Outcome.unavailable();
        }
        String id = a.identity().executionId();
        try (var client = clients.apply(t, policy(t, id, stop))) {
            var jobs = client.describeJobs(r -> r.jobs(id)).jobs();
            if (jobs.size() != 1) return Outcome.unavailable();
            var job = jobs.getFirst();
            if (!id.equals(job.jobId()) || !(prefix(t) + "job/" + id).equals(job.jobArn())
                    || !("atlas-" + a.correlationToken()).equals(job.jobName())
                    || !t.resourceArn().equals(job.jobQueue()) || !definition(t).equals(job.jobDefinition())
                    || job.statusAsString() == null) return Outcome.unavailable();
            String state = job.statusAsString();
            if (stop && QUEUED.contains(state)) {
                client.cancelJob(r -> r.jobId(id).reason(STOP));
                return Outcome.noChange();
            }
            if (stop && ("STARTING".equals(state) || "RUNNING".equals(state))) {
                client.terminateJob(r -> r.jobId(id).reason(STOP));
                return Outcome.noChange();
            }
            // v1 has no QUEUED status. Do not invent start evidence while waiting or retrying.
            if (QUEUED.contains(state) || "STARTING".equals(state)) return Outcome.noChange();
            Status status = switch (state) {
                case "RUNNING" -> Status.RUNNING;
                case "SUCCEEDED" -> Status.SUCCEEDED;
                case "FAILED" -> STOP.equals(job.statusReason()) ? Status.CANCELLED : Status.FAILED;
                default -> null;
            };
            if (status == null) return Outcome.unavailable();
            return new Outcome(OutcomeKind.EVIDENCE, status, a.identity(), state, evidence(job));
        } catch (SdkException | CredentialUnavailable unavailable) {
            return Outcome.unavailable();
        }
    }

    private Evidence evidence(JobDetail job) {
        var facts = new HashMap<String, Object>();
        facts.put("nativeAttempts", job.attempts().size());
        if (job.retryStrategy() != null && job.retryStrategy().attempts() != null) {
            facts.put("attemptLimit", job.retryStrategy().attempts());
        }
        for (int i = 0; i < Math.min(10, job.attempts().size()); i++) {
            var container = job.attempts().get(i).container();
            if (container != null && container.exitCode() != null) facts.put("exit" + (i + 1), container.exitCode());
        }
        if (job.startedAt() != null && job.startedAt() > 0) facts.put("startedAtMs", job.startedAt());
        if (job.stoppedAt() != null && job.stoppedAt() > 0) facts.put("stoppedAtMs", job.stoppedAt());
        if (STOP.equals(job.statusReason())) facts.put("authorizedStop", true);
        if (job.container() != null && job.container().exitCode() != null) facts.put("exitCode", job.container().exitCode());
        return new Evidence("AWS_BATCH_DESCRIBE_JOBS", job.jobId(), facts);
    }
}

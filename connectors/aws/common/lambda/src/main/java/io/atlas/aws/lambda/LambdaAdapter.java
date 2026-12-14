package io.atlas.aws.lambda;

import com.fasterxml.jackson.databind.JsonNode;
import io.atlas.aws.auth.AwsSignedTransport.Response;
import io.atlas.aws.auth.AwsTargetClients.CredentialUnavailable;
import io.atlas.aws.events.SqsEventPoller;
import io.atlas.platform.contracts.AuthorizedTarget;
import io.atlas.platform.contracts.ContractJson;
import io.atlas.platform.contracts.ExecutionObservation.Evidence;
import io.atlas.platform.contracts.NativeAdapter;
import io.atlas.platform.contracts.NativeEvent;
import io.atlas.platform.contracts.NativeEventDecoder;
import io.atlas.platform.contracts.NativeExecutionAdapter.Disposition;
import io.atlas.platform.contracts.NativeObservationAdapter.Status;
import io.atlas.platform.contracts.ScopedNativeIdentity;
import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

public final class LambdaAdapter implements NativeAdapter<LambdaAdapter.Parameters>, NativeEventDecoder {
    public enum Mode { SYNC, ASYNC }

    public record Parameters(LocalDate businessDate, boolean dryRun) {}

    private static final Set<String> DEFINITIVE_ERRORS = Set.of("AccessDeniedException",
            "ResourceNotFoundException", "InvalidParameterValueException", "InvalidRequestContentException",
            "RequestTooLargeException", "UnsupportedMediaTypeException", "TooManyRequestsException",
            "InvalidSignatureException", "UnrecognizedClientException", "ExpiredTokenException");
    private static final Set<String> CONFIG_FIELDS = Set.of("invokeTimeoutSeconds", "evidenceTimeoutSeconds",
            "resultFields", "eventQueueArn");
    private static final String FUNCTION = "[A-Za-z0-9_-]{1,64}:[1-9][0-9]{0,17}";
    private final com.fasterxml.jackson.databind.ObjectMapper mapper = ContractJson.mapper();
    private final Mode mode;
    private final LambdaInvokeClient client;

    public LambdaAdapter(Mode mode, LambdaInvokeClient client) {
        this.mode = mode;
        this.client = client;
    }

    @Override
    public void validateTarget(AuthorizedTarget target) {
        String prefix = "arn:" + target.partition() + ":lambda:" + target.region() + ":" + target.accountId() + ":function:";
        String expectedMode = mode == Mode.ASYNC ? "LAMBDA_ASYNC" : "LAMBDA_SYNC";
        if (!target.resourceArn().startsWith(prefix) || !target.resourceArn().substring(prefix.length()).matches(FUNCTION)
                || !expectedMode.equals(target.jobType())) {
            throw new IllegalArgumentException("LAMBDA_REQUIRES_PINNED_FUNCTION_VERSION");
        }
        var config = target.configuration();
        if (!config.properties().stream().allMatch(field -> CONFIG_FIELDS.contains(field.getKey()))
                || !boundedInt(config.path("invokeTimeoutSeconds"), 1, 30)
                || !boundedInt(config.path("evidenceTimeoutSeconds"), 1, 604_800)) {
            throw new IllegalArgumentException("INVALID_LAMBDA_TARGET_SETTINGS");
        }
        var fields = config.path("resultFields");
        if (!fields.isArray() || fields.size() > 8) {
            throw new IllegalArgumentException("INVALID_LAMBDA_RESULT_ALLOWLIST");
        }
        var names = new HashSet<String>();
        fields.forEach(field -> {
            if (!field.isTextual() || !field.asText().matches("[A-Za-z][A-Za-z0-9_]{0,30}")
                    || !names.add(field.asText())) {
                throw new IllegalArgumentException("INVALID_LAMBDA_RESULT_ALLOWLIST");
            }
        });
        var queue = config.path("eventQueueArn");
        if (queue.isTextual()) {
            SqsEventPoller.validateQueue(target, queue.textValue());
        } else if (!queue.isMissingNode() || mode == Mode.ASYNC) {
            throw new IllegalArgumentException("LAMBDA_EVENT_QUEUE_REQUIRED_OR_INVALID");
        }
    }

    @Override
    public Parameters parameters(AuthorizedTarget target, JsonNode parameters) {
        var date = parameters.path("businessDate");
        var dryRun = parameters.path("dryRun");
        if (!date.isTextual() || !date.asText().matches("[0-9]{4}-[0-9]{2}-[0-9]{2}")
                || !dryRun.isMissingNode() && !dryRun.isBoolean()
                || parameters.size() != (dryRun.isMissingNode() ? 1 : 2)) {
            throw new IllegalArgumentException("INVALID_LAMBDA_PARAMETERS");
        }
        try {
            return new Parameters(LocalDate.parse(date.textValue()), dryRun.asBoolean(false));
        } catch (java.time.DateTimeException invalid) {
            throw new IllegalArgumentException("INVALID_LAMBDA_BUSINESS_DATE");
        }
    }

    @Override
    public Receipt submit(Attempt<Parameters> attempt) {
        var target = attempt.target();
        var parameters = attempt.parameters();
        var payload = mapper.createObjectNode();
        var command = attempt.command();
        payload.putObject("_atlas").put("tenantId", command.tenantId()).put("jobRunId", command.jobRunId())
                .put("attemptId", command.attemptId()).put("targetRef", command.targetRef())
                .put("targetVersion", command.targetVersion()).put("token", attempt.correlationToken());
        payload.putObject("parameters").put("businessDate", parameters.businessDate().toString())
                .put("dryRun", parameters.dryRun());
        try {
            var response = client.invoke(target, mode == Mode.SYNC ? "RequestResponse" : "Event",
                    mapper.writeValueAsBytes(payload), Duration.ofSeconds(target.configuration().path("invokeTimeoutSeconds").asInt()));
            return receipt(attempt, response);
        } catch (CredentialUnavailable beforeInvoke) {
            return rejected("TARGET_CREDENTIAL_UNAVAILABLE");
        } catch (IOException lostResponse) {
            return uncertain("INVOKE_RESPONSE_UNAVAILABLE");
        }
    }

    private Receipt receipt(Attempt<Parameters> attempt, Response response) {
        if (response.status() != (mode == Mode.SYNC ? 200 : 202)) {
            String error = java.util.Objects.toString(response.header("x-amzn-errortype"), "").split(":", 2)[0];
            return response.status() >= 400 && response.status() < 500 && DEFINITIVE_ERRORS.contains(error)
                    ? rejected(error) : uncertain("INVOKE_OUTCOME_UNVERIFIED");
        }
        String requestId = response.header("x-amzn-requestid");
        if (!safeId(requestId)) {
            return uncertain("INVOKE_REQUEST_ID_UNVERIFIED");
        }
        var identity = identity(attempt.target(), attempt.correlationToken());
        var facts = new HashMap<String, Object>();
        facts.put("transportStatus", response.status());
        facts.put("invokeRequestId", requestId);
        if (mode == Mode.ASYNC) {
            return new Receipt(Disposition.ACKNOWLEDGED, identity, "HTTP_202",
                    evidence("AWS_LAMBDA_INVOKE", "LAMBDA_EVENT_ACCEPTED", facts), null);
        }
        String version = response.header("x-amz-executed-version");
        if (!version(attempt.target()).equals(version)) {
            return uncertain("LAMBDA_EXECUTED_VERSION_UNVERIFIED");
        }
        boolean functionError = response.header("x-amz-function-error") != null;
        facts.put("executedVersion", version);
        facts.put("functionError", functionError);
        if (!functionError && !response.truncated()) {
            try {
                facts.putAll(resultFacts(attempt.target(), mapper.readTree(response.body())));
            } catch (IOException malformedResult) {
                facts.put("resultUnavailable", true);
            }
        }
        if (response.truncated()) {
            facts.put("resultTruncated", true);
        }
        var evidence = evidence("AWS_LAMBDA_INVOKE", "LAMBDA_FUNCTION_RESPONSE", facts);
        var outcome = terminal(identity, functionError, evidence, functionError ? "FUNCTION_ERROR" : "RETURNED");
        return new Receipt(Disposition.ACKNOWLEDGED, identity, outcome.nativeStatus(), evidence, outcome);
    }

    @Override
    public Outcome observe(Attempt<Parameters> attempt) {
        return Instant.now().isBefore(attempt.dispatchedAt().plusSeconds(
                attempt.target().configuration().path("evidenceTimeoutSeconds").asInt()))
                ? Outcome.noChange() : Outcome.unavailable();
    }

    @Override
    public Outcome reconcile(Attempt<Parameters> attempt) {
        // The worker compares authenticated queue evidence against the durable token. Invoke has no status read API.
        return source(attempt.target()).isPresent() ? Outcome.noChange() : Outcome.unsupported();
    }

    @Override
    public Optional<String> source(AuthorizedTarget target) {
        return Optional.ofNullable(target.configuration().path("eventQueueArn").textValue());
    }

    @Override
    public NativeEvent decode(AuthorizedTarget target, JsonNode payload) {
        return mode == Mode.ASYNC ? decodeDestination(target, payload) : decodeLedger(target, payload);
    }

    private NativeEvent decodeDestination(AuthorizedTarget target, JsonNode payload) {
        var context = payload.path("requestContext");
        var result = payload.path("responseContext");
        int status = result.path("statusCode").asInt(-1);
        String condition = context.path("condition").asText();
        boolean success = "Success".equals(condition) && status == 200 && !result.hasNonNull("functionError");
        boolean failure = Set.of("RetriesExhausted", "EventAgeExceeded").contains(condition);
        String qualifiedArn = context.path("functionArn").asText();
        String executedVersion = result.path("executedVersion").asText();
        // Some discarded events never executed. The destination still has to identify the exact registered version.
        boolean matchingVersion = version(target).equals(executedVersion)
                || "EventAgeExceeded".equals(condition) && executedVersion.isEmpty();
        if (!"1.0".equals(payload.path("version").asText()) || !target.resourceArn().equals(qualifiedArn)
                || !matchingVersion || !(success || failure)
                || !boundedInt(context.path("approximateInvokeCount"), 0, Integer.MAX_VALUE)) {
            throw new IllegalArgumentException("UNVERIFIED_LAMBDA_DESTINATION");
        }
        var facts = new HashMap<String, Object>();
        facts.put("invokeCount", context.path("approximateInvokeCount").intValue());
        facts.put("condition", condition);
        if (!executedVersion.isEmpty()) {
            facts.put("executedVersion", executedVersion);
        }
        if (success) {
            facts.putAll(resultFacts(target, payload.path("responsePayload")));
        }
        return event(target, payload.path("requestPayload").path("_atlas"), context.path("requestId").textValue(),
                failure, condition, "AWS_LAMBDA_DESTINATION", facts);
    }

    private NativeEvent decodeLedger(AuthorizedTarget target, JsonNode payload) {
        String status = payload.path("technicalStatus").asText();
        if (payload.path("schemaVersion").asInt() != 1
                || !target.resourceArn().equals(payload.path("functionArn").asText())
                || !version(target).equals(payload.path("executedVersion").asText())
                || !Set.of("SUCCEEDED", "FAILED").contains(status)) {
            throw new IllegalArgumentException("UNVERIFIED_LAMBDA_EXECUTION_LEDGER");
        }
        boolean failed = "FAILED".equals(status);
        return event(target, payload.path("_atlas"), payload.path("executionRecordId").textValue(), failed,
                status, "AWS_LAMBDA_EXECUTION_LEDGER", failed ? Map.of() : resultFacts(target, payload.path("result")));
    }

    private NativeEvent event(AuthorizedTarget target, JsonNode binding, String eventId, boolean failed,
            String nativeStatus, String source, Map<String, Object> facts) {
        if (!safeId(eventId) || !target.tenantId().equals(binding.path("tenantId").textValue())
                || !target.targetRef().equals(binding.path("targetRef").textValue())
                || !boundedInt(binding.path("targetVersion"), target.targetVersion(), target.targetVersion())) {
            throw new IllegalArgumentException("UNVERIFIED_LAMBDA_EVENT_BINDING");
        }
        String token = binding.path("token").textValue();
        var outcome = terminal(identity(target, token), failed, evidence(source, eventId, facts), nativeStatus);
        return new NativeEvent(eventId, target.tenantId(), binding.path("jobRunId").textValue(),
                binding.path("attemptId").textValue(), target.targetRef(), target.targetVersion(), token, outcome);
    }

    private Map<String, Object> resultFacts(AuthorizedTarget target, JsonNode payload) {
        var facts = new HashMap<String, Object>();
        if (payload != null && payload.isObject()) {
            target.configuration().path("resultFields").forEach(name -> {
                var value = payload.path(name.textValue());
                if (value.isBoolean()) {
                    facts.put("result_" + name.textValue(), value.booleanValue());
                } else if (value.isNumber() && Double.isFinite(value.doubleValue())) {
                    facts.put("result_" + name.textValue(), value.numberValue());
                }
            });
        }
        return facts;
    }

    private boolean boundedInt(JsonNode value, int min, int max) {
        return value.isIntegralNumber() && value.canConvertToInt() && value.intValue() >= min && value.intValue() <= max;
    }

    private boolean safeId(String value) {
        return value != null && value.matches("[A-Za-z0-9_.:-]{1,128}");
    }

    private String version(AuthorizedTarget target) {
        return target.resourceArn().substring(target.resourceArn().lastIndexOf(':') + 1);
    }

    private ScopedNativeIdentity identity(AuthorizedTarget target, String correlationToken) {
        return new ScopedNativeIdentity(target.accountId(), target.region(), target.resourceArn(), correlationToken);
    }

    private Outcome terminal(ScopedNativeIdentity identity, boolean failed, Evidence evidence, String nativeStatus) {
        return new Outcome(OutcomeKind.EVIDENCE, failed ? Status.FAILED : Status.SUCCEEDED, identity, nativeStatus, evidence);
    }

    private Receipt rejected(String code) {
        return new Receipt(Disposition.REJECTED, null, code, evidence("AWS_LAMBDA_INVOKE", code, Map.of()), null);
    }

    private Receipt uncertain(String code) {
        return new Receipt(Disposition.UNCERTAIN, null, code, evidence("AWS_LAMBDA_INVOKE", code, Map.of()), null);
    }

    private Evidence evidence(String source, String reference, Map<String, Object> facts) {
        return new Evidence(source, reference, facts);
    }
}

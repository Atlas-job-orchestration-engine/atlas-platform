package io.atlas.aws.lambdasync;

import io.atlas.aws.auth.AwsSignedTransport.Response;
import io.atlas.aws.auth.AwsTargetClients.CredentialUnavailable;
import io.atlas.aws.lambda.LambdaAdapter;
import io.atlas.aws.lambda.LambdaInvokeClient;
import io.atlas.platform.contracts.AuthorizedTarget;
import io.atlas.platform.contracts.ContractJson;
import io.atlas.platform.contracts.ExecutionCommand;
import io.atlas.platform.contracts.NativeAdapter.Attempt;
import io.atlas.platform.contracts.NativeAdapter.OutcomeKind;
import io.atlas.platform.contracts.NativeExecutionAdapter.Disposition;
import io.atlas.platform.contracts.NativeObservationAdapter.Status;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class LambdaSyncTest {
    private static final String TOKEN = "44444444-4444-4444-8444-444444444444";
    private final com.fasterxml.jackson.databind.ObjectMapper mapper = ContractJson.mapper();

    @Test
    void requestResponsePinsVersionAndPublishesAllowlistedFacts() throws Exception {
        var adapter = adapter((target, type, payload, timeout) -> {
            assertEquals("RequestResponse", type);
            assertTrue(target.resourceArn().endsWith(":7"));
            assertEquals(Duration.ofSeconds(15), timeout);
            var body = mapper.readTree(payload);
            assertEquals(TOKEN, body.path("_atlas").path("token").asText());
            assertEquals("attempt-1", body.path("_atlas").path("attemptId").asText());
            assertEquals("2026-12-14", body.path("parameters").path("businessDate").asText());
            return response(200, Map.of("X-Amzn-RequestId", List.of("invoke-1"),
                    "X-Amz-Executed-Version", List.of("7")), """
                            {"recordsProcessed":3,"checksPassed":true,"secret":"drop","extra":7}
                            """);
        });
        var result = adapter.submit(attempt(adapter));
        assertEquals(Disposition.ACKNOWLEDGED, result.disposition());
        assertEquals(Status.SUCCEEDED, result.terminal().status());
        assertEquals(TOKEN, result.identity().executionId());
        assertEquals(Map.of("transportStatus", 200, "invokeRequestId", "invoke-1", "executedVersion", "7",
                "functionError", false, "result_recordsProcessed", 3, "result_checksPassed", true),
                result.terminal().evidence().facts());
    }

    @Test
    void mapsFunctionErrorIndependentlyOfTransportStatus() throws Exception {
        var adapter = adapter((target, type, payload, timeout) -> response(200, Map.of(
                "x-amzn-requestid", List.of("invoke-2"), "x-amz-executed-version", List.of("7"),
                "x-amz-function-error", List.of("Unhandled")), mapper.createObjectNode().put("errorMessage", "drop").toString()));
        var result = adapter.submit(attempt(adapter));
        assertEquals(Disposition.ACKNOWLEDGED, result.disposition());
        assertEquals(Status.FAILED, result.terminal().status());
        assertEquals(true, result.evidence().facts().get("functionError"));
        assertEquals(200, result.evidence().facts().get("transportStatus"));
        assertFalse(result.evidence().facts().containsKey("errorMessage"));
    }

    @Test
    void distinguishesDefiniteDenialFromAmbiguousTimeoutAndWrongVersion() throws Exception {
        var denied = adapter((target, type, payload, timeout) -> response(403,
                Map.of("X-Amzn-ErrorType", List.of("AccessDeniedException")), "{}"));
        assertEquals(Disposition.REJECTED, denied.submit(attempt(denied)).disposition());
        var unavailable = adapter((target, type, payload, timeout) -> { throw new CredentialUnavailable(); });
        assertEquals(Disposition.REJECTED, unavailable.submit(attempt(unavailable)).disposition());
        var wrongVersion = adapter((target, type, payload, timeout) -> response(200, Map.of(
                "x-amzn-requestid", List.of("invoke-3"), "x-amz-executed-version", List.of("8")), "{}"));
        assertEquals(Disposition.UNCERTAIN, wrongVersion.submit(attempt(wrongVersion)).disposition());

        var calls = new AtomicInteger();
        var timeout = adapter((target, type, payload, bound) -> {
            calls.incrementAndGet();
            throw new IOException("response lost");
        });
        var original = attempt(timeout);
        assertEquals(Disposition.UNCERTAIN, timeout.submit(original).disposition());
        assertEquals(OutcomeKind.NO_CHANGE, timeout.reconcile(original).kind());
        assertEquals(OutcomeKind.UNSUPPORTED, timeout.cancel(original).kind());
        assertEquals(1, calls.get());
    }

    @Test
    void acceptsOnlyScopedLedgerRecordsAndRejectsInvalidParameters() throws Exception {
        var adapter = adapter((target, type, payload, timeout) -> { throw new AssertionError(); });
        var attempt = attempt(adapter);
        var ledger = (com.fasterxml.jackson.databind.node.ObjectNode) fixture("ledger-success.json");
        var event = adapter.decode(attempt.target(), ledger);
        assertEquals(Status.SUCCEEDED, event.outcome().status());
        assertEquals(TOKEN, event.correlationToken());
        ledger.put("executedVersion", "8");
        assertThrows(IllegalArgumentException.class, () -> adapter.decode(attempt.target(), ledger));
        assertThrows(IllegalArgumentException.class, () -> adapter.parameters(attempt.target(),
                mapper.readTree("{\"businessDate\":\"2026-02-30\"}")));
    }

    private LambdaAdapter adapter(LambdaInvokeClient client) {
        return new LambdaAdapter(LambdaAdapter.Mode.SYNC, client);
    }

    private Attempt<LambdaAdapter.Parameters> attempt(LambdaAdapter adapter) throws Exception {
        var target = mapper.treeToValue(fixture("registry.v1.json").path("targets").get(0), AuthorizedTarget.class);
        var command = mapper.treeToValue(fixture("request.v1.json"), ExecutionCommand.class);
        adapter.validateTarget(target);
        assertTrue(target.authorizes(command));
        return new Attempt<>(command, target, adapter.parameters(target, command.parameters()), TOKEN,
                Instant.now(), null, "PENDING");
    }

    private com.fasterxml.jackson.databind.JsonNode fixture(String name) throws IOException {
        return mapper.readTree(Files.readString(Path.of("fixtures", name)));
    }

    private Response response(int code, Map<String, List<String>> headers, String body) {
        return new Response(code, headers, body.getBytes(StandardCharsets.UTF_8), false);
    }
}

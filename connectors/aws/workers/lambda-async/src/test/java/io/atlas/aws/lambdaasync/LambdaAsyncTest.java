package io.atlas.aws.lambdaasync;

import com.fasterxml.jackson.databind.node.ObjectNode;
import io.atlas.aws.auth.AwsSignedTransport.Response;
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
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class LambdaAsyncTest {
    private static final String TOKEN = "44444444-4444-4444-8444-444444444444";
    private final com.fasterxml.jackson.databind.ObjectMapper mapper = ContractJson.mapper();

    @Test
    void accepted202HasNoTerminalOutcomeAndMissingEvidenceBecomesUnavailable() throws Exception {
        var adapter = adapter((target, type, payload, timeout) -> {
            assertEquals("Event", type);
            assertEquals(Duration.ofSeconds(5), timeout);
            assertEquals(TOKEN, mapper.readTree(payload).path("_atlas").path("token").asText());
            return new Response(202, Map.of("x-amzn-requestid", List.of("request-1")), new byte[0], false);
        });
        var attempt = attempt(adapter, Instant.now());
        var receipt = adapter.submit(attempt);
        assertEquals(Disposition.ACKNOWLEDGED, receipt.disposition());
        assertEquals("HTTP_202", receipt.nativeStatus());
        assertNull(receipt.terminal());
        assertEquals(OutcomeKind.NO_CHANGE, adapter.observe(attempt).kind());
        assertEquals(OutcomeKind.UNAVAILABLE, adapter.observe(attempt(adapter, Instant.now().minusSeconds(130))).kind());
        assertEquals(OutcomeKind.UNSUPPORTED, adapter.cancel(attempt).kind());
    }

    @Test
    void normalizesTrustedDestinationRetryAndRejectsMismatchedProvenance() throws Exception {
        var adapter = adapter((target, type, payload, timeout) -> { throw new AssertionError(); });
        var target = attempt(adapter, Instant.now()).target();
        var destination = fixture("destination-success.json");
        var event = adapter.decode(target, destination);
        assertEquals(Status.SUCCEEDED, event.outcome().status());
        assertEquals(TOKEN, event.outcome().identity().executionId());
        assertEquals(2, event.outcome().evidence().facts().get("invokeCount"));
        assertEquals(3, event.outcome().evidence().facts().get("result_recordsProcessed"));
        assertEquals(event, adapter.decode(target, destination.deepCopy()));
        assertFalse(event.outcome().evidence().facts().containsKey("ignoredText"));

        var mismatches = List.of(
                new String[]{"requestContext", "functionArn", target.resourceArn().replace(":7", ":8")},
                new String[]{"requestContext", "functionArn", target.resourceArn().replace("111122223333", "222233334444")},
                new String[]{"requestContext", "functionArn", target.resourceArn().replace("us-east-1", "us-west-2")},
                new String[]{"responseContext", "executedVersion", "8"},
                new String[]{"requestPayload/_atlas", "tenantId", "another-tenant"});
        for (String[] mismatch : mismatches) {
            var changed = destination.deepCopy();
            ((ObjectNode) changed.at("/" + mismatch[0])).put(mismatch[1], mismatch[2]);
            assertThrows(IllegalArgumentException.class, () -> adapter.decode(target, changed));
        }
        destination.withObject("/requestContext").put("condition", "RetriesExhausted");
        destination.withObject("/responseContext").put("functionError", "Unhandled");
        assertEquals(Status.FAILED, adapter.decode(target, destination).outcome().status());
    }

    @Test
    void treatsAmbiguousInvokeAsUncertainWithoutSubmittingDuringReconciliation() throws Exception {
        var adapter = adapter((target, type, payload, timeout) -> {
            throw new IOException("connection reset");
        });
        var attempt = attempt(adapter, Instant.now());
        assertEquals(Disposition.UNCERTAIN, adapter.submit(attempt).disposition());
        assertEquals(OutcomeKind.NO_CHANGE, adapter.reconcile(attempt).kind());
    }

    private LambdaAdapter adapter(LambdaInvokeClient client) {
        return new LambdaAdapter(LambdaAdapter.Mode.ASYNC, client);
    }

    private Attempt<LambdaAdapter.Parameters> attempt(LambdaAdapter adapter, Instant at) throws Exception {
        var target = mapper.treeToValue(fixture("registry.v1.json").path("targets").get(0), AuthorizedTarget.class);
        var command = mapper.treeToValue(fixture("request.v1.json"), ExecutionCommand.class);
        adapter.validateTarget(target);
        return new Attempt<>(command, target, adapter.parameters(target, command.parameters()), TOKEN, at, null, "PENDING");
    }

    private ObjectNode fixture(String name) throws IOException {
        return (ObjectNode) mapper.readTree(Files.readString(Path.of("fixtures", name)));
    }
}

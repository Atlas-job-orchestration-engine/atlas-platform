package io.atlas.aws.integration;

import com.fasterxml.jackson.databind.node.ObjectNode;
import io.atlas.platform.contracts.AuthorizedTarget;
import io.atlas.platform.contracts.ContractJson;
import io.atlas.platform.contracts.ExecutionCommand;
import io.atlas.platform.contracts.ExecutionObservation;
import io.atlas.platform.contracts.ExecutionObservation.Evidence;
import io.atlas.platform.contracts.ScopedNativeIdentity;
import io.atlas.platform.contracts.WorkerRoute;
import io.atlas.platform.routing.CoordinatorStore;
import io.atlas.platform.routing.CoordinatorStore.Admission;
import io.atlas.platform.routing.CoordinatorStore.Intake;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.time.Instant;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import static org.junit.jupiter.api.Assertions.*;

@EnabledIfSystemProperty(named = "atlas.native.conformance", matches = "true")
class CoordinatorIntakeConformanceTest {
    private final com.fasterxml.jackson.databind.ObjectMapper mapper = ContractJson.mapper();
    private final CoordinatorStore store = new CoordinatorStore();

    @Test
    void persistsPinnedOutboxAndPreventsUnverifiedOrStaleEvidenceFromBecomingTerminal() throws Exception {
        String db = System.getenv().getOrDefault("ATLAS_SMOKE_JDBC", "jdbc:postgresql://127.0.0.1:45432/");
        try (Connection tx = DriverManager.getConnection(db + "atlas_coordinator_test",
                "atlas_coordinator_test", "local_coordinator")) {
            tx.setAutoCommit(false);
            try (var migration = CoordinatorStore.class.getResourceAsStream("/coordinator/connector-routing-v1.sql");
                 var sql = tx.createStatement()) {
                assertNotNull(migration);
                sql.execute(new String(migration.readAllBytes(), java.nio.charset.StandardCharsets.UTF_8));
            }
            var route = WorkerRoute.aws("glue", "GLUE_ETL_JOB");
            ObjectNode request = (ObjectNode) mapper.readTree(Files.readString(Path.of("..", "..", "..",
                    "connector-platform", "contracts", "src", "main", "resources", "fixtures", "execution-requested.v1.json")));
            var first = mapper.treeToValue(request, ExecutionCommand.class);
            store.pinAndEnqueue(tx, first, null, null, Admission.SIMULATOR);
            store.pinAndEnqueue(tx, first, null, null, Admission.SIMULATOR);
            var control = request.deepCopy();
            control.remove(java.util.List.of("attemptNumber", "jobDefinitionVersion", "effectivePriority",
                    "parameters", "submissionDeadlineAt"));
            control.put("eventType", ExecutionCommand.CONTROL).put("eventId", "r1-control").put("controlAction", "CANCEL")
                    .put("controlRequestId", "cancel-r1");
            store.enqueueControl(tx, mapper.treeToValue(control, ExecutionCommand.class));

            try (var query = tx.prepareStatement("""
                    SELECT count(*) FROM atlas_connector_command_outbox WHERE topic = ? AND partition_key = ?
                    """)) {
                query.setString(1, route.commandTopic());
                query.setString(2, first.key());
                try (var row = query.executeQuery()) {
                    assertTrue(row.next());
                    assertEquals(2, row.getInt(1));
                }
            }
            var accepted = observation(first, 1, "COMMAND_ACCEPTED", "SUBMITTING", null);
            assertEquals(Intake.QUARANTINED, store.intake(tx, "wrong-topic", first.key(), accepted));
            assertEquals(Intake.ACCEPTED, store.intake(tx, route.observationTopic(), first.key(), accepted));
            assertEquals(Intake.DUPLICATE, store.intake(tx, route.observationTopic(), first.key(), accepted));
            assertEquals(Intake.QUARANTINED, store.intake(tx, route.observationTopic(), first.key(),
                    accepted.deepCopy().put("correlationId", "conflict")));
            assertEquals(Intake.RETRY_SEQUENCE_GAP, store.intake(tx, route.observationTopic(), first.key(),
                    observation(first, 3, "SUBMISSION_ACKNOWLEDGED", "SUBMITTED", null)));

            var second = mapper.treeToValue(request.deepCopy().put("attemptId", "attempt-2")
                    .put("eventId", UUID.randomUUID().toString()).put("idempotencyKey", "local:job-1:2"),
                    ExecutionCommand.class);
            store.pinAndEnqueue(tx, second, null, first.attemptId(), Admission.SIMULATOR);
            assertEquals(Intake.QUARANTINED, store.intake(tx, route.observationTopic(), first.key(),
                    observation(first, 2, "NATIVE_TERMINAL", "SUCCEEDED", null)));

            var asyncRoute = WorkerRoute.aws("lambda-async", "LAMBDA_ASYNC");
            var directory = Path.of("..", "workers", "lambda-async", "fixtures");
            var nativeRequest = mapper.readValue(directory.resolve("request.v1.json").toFile(), ExecutionCommand.class);
            var nativeTarget = mapper.treeToValue(mapper.readTree(directory.resolve("registry.v1.json").toFile())
                    .path("targets").get(0), AuthorizedTarget.class);
            assertThrows(IllegalArgumentException.class,
                    () -> store.pinAndEnqueue(tx, nativeRequest, nativeTarget, null, Admission.NATIVE));
            seedApprovedTestAttempt(tx, asyncRoute, nativeRequest, nativeTarget);
            var acceptedForDelivery = (ObjectNode) mapper.readTree(directory.resolve("observation.v1.json").toFile());
            assertEquals(Intake.ACCEPTED, store.intake(tx, asyncRoute.observationTopic(), nativeRequest.key(),
                    observation(nativeRequest, 1, "COMMAND_ACCEPTED", "SUBMITTING", null)));
            assertEquals(Intake.ACCEPTED, store.intake(tx, asyncRoute.observationTopic(), nativeRequest.key(),
                    acceptedForDelivery));
            var wrongIdentity = new ScopedNativeIdentity(nativeTarget.accountId(), nativeTarget.region(),
                    nativeTarget.resourceArn(), "another-execution");
            assertEquals(Intake.QUARANTINED, store.intake(tx, asyncRoute.observationTopic(), nativeRequest.key(),
                    observation(nativeRequest, 3, "NATIVE_TERMINAL", "SUCCEEDED", wrongIdentity)));
            var verifiedIdentity = mapper.treeToValue(acceptedForDelivery.path("nativeIdentity"), ScopedNativeIdentity.class);
            assertEquals(Intake.TERMINAL_EVIDENCE, store.intake(tx, asyncRoute.observationTopic(), nativeRequest.key(),
                    observation(nativeRequest, 3, "NATIVE_TERMINAL", "SUCCEEDED", verifiedIdentity)));
            tx.rollback();
        }
    }

    private ObjectNode observation(ExecutionCommand command, int sequence, String kind, String status,
            ScopedNativeIdentity identity) {
        var now = Instant.now();
        return mapper.valueToTree(ExecutionObservation.from(command, now, sequence, kind, status,
                identity == null ? null : identity.executionId(), null, new Evidence("FAKE_NATIVE", "CONFORMANCE"), identity));
    }

    private void seedApprovedTestAttempt(Connection tx, WorkerRoute route, ExecutionCommand request,
            AuthorizedTarget target) throws Exception {
        // Model an approved binding for intake tests without enabling it in the real catalog.
        try (var insert = tx.prepareStatement("""
                INSERT INTO atlas_connector_attempt (tenant_id, job_run_id, attempt_id, idempotency_key,
                    request_json, route_json, target_json) VALUES (?, ?, ?, ?, ?, ?, ?)
                """)) {
            insert.setString(1, request.tenantId());
            insert.setString(2, request.jobRunId());
            insert.setString(3, request.attemptId());
            insert.setString(4, request.idempotencyKey());
            insert.setString(5, mapper.writeValueAsString(request));
            insert.setString(6, mapper.writeValueAsString(route));
            insert.setString(7, mapper.writeValueAsString(target));
            insert.executeUpdate();
        }
        try (var insert = tx.prepareStatement("""
                INSERT INTO atlas_connector_current_attempt (tenant_id, job_run_id, attempt_id) VALUES (?, ?, ?)
                """)) {
            insert.setString(1, request.tenantId());
            insert.setString(2, request.jobRunId());
            insert.setString(3, request.attemptId());
            insert.executeUpdate();
        }
    }
}

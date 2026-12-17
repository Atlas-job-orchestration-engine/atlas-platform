package io.atlas.aws.integration.cli;

import io.atlas.platform.contracts.AuthorizedTarget;
import io.atlas.platform.contracts.ExecutionCommand;
import io.atlas.platform.contracts.ExecutionObservation;
import io.atlas.platform.routing.PinnedAttempt;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.BufferedReader;
import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.io.PrintStream;
import java.io.StringReader;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.io.TempDir;
import com.fasterxml.jackson.databind.node.ObjectNode;

import static io.atlas.aws.integration.cli.AtlasCli.*;
import static org.junit.jupiter.api.Assertions.*;

class AtlasCliTest {
    private final ByteArrayOutputStream output = new ByteArrayOutputStream();
    private static final Path CLI = Path.of("src/test/cli");
    @TempDir Path temp;

    private static String example(String worker) {
        return CLI.resolve("examples/" + worker + ".json").toAbsolutePath().toString();
    }

    private ObjectNode sample(String worker) throws Exception {
        return (ObjectNode) JSON.readTree(Path.of(example(worker)).toFile());
    }

    private String save(ObjectNode doc) throws Exception {
        return Files.writeString(temp.resolve("my registration.json"), pretty(doc)).toString();
    }

    private final Job job = new Job("test-node", 2, "STANDARD", 300);

    private String run(String input, String... args) throws Exception {
        output.reset();
        new AtlasCli(new BufferedReader(new StringReader(input)), new PrintStream(output)).run(args);
        return output.toString(StandardCharsets.UTF_8);
    }

    @ParameterizedTest
    @ValueSource(strings = {"batch", "ec2-ssm", "ecs", "lambda-sync", "lambda-async", "glue"})
    void offlineWireContractsAndRouting(String worker) throws Exception {
        var route = route(worker);
        for (String scenario : SCENARIOS) {
            var request = job.simulator(route, scenario);
            assertEquals(request, JSON.readValue(JSON.writeValueAsBytes(request), ExecutionCommand.class));
            var pin = new PinnedAttempt(request, route);
            assertEquals(route.commandTopic(), pin.commandDestination(request));
            var observations = simulate(request);
            assertEquals(expected(request), observations.stream().map(ExecutionObservation::executionStatus).toList());
            int sequence = 0;
            for (var observation : observations) {
                assertEquals(++sequence, observation.observationSequence());
                assertEquals(request.eventId(), observation.causationId());
                assertTrue(pin.matchesObservation(route.observationTopic(), request.key(), observation));
                assertFalse(pin.matchesObservation(route.commandTopic(), request.key(), observation));
                assertFalse(pin.matchesObservation(route.observationTopic(), "wrong-key", observation));
                if (sequence > 1) assertEquals(observations.get(1).nativeExecutionId(), observation.nativeExecutionId());
            }
            String trace = run("", "--offline", save(sample(worker).put("simulationScenario", scenario)));
            assertTrue(trace.contains("TEST_JOB_REQUESTED"));
            assertTrue(trace.contains("#" + sequence + " " + observations.getLast().executionStatus()));
            assertFalse(trace.contains("arn:") || trace.contains("roleArn") || trace.contains("externalIdRef"));
            assertTrue(trace.contains("OFFLINE") && trace.contains(route.commandTopic()) && trace.contains(route.observationTopic()));
            assertFalse(trace.contains("PUBLISHED"));
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"batch", "ec2-ssm", "ecs", "lambda-sync", "lambda-async"})
    void draftKeepsAuthorityOffKafka(String worker) throws Exception {
        String trace = run("", "--register", example(worker));
        assertFalse(trace.contains("PUBLISHED"));
        var documents = trace.split("(?m)^\\{\\n");
        assertEquals(7, documents.length);
        var trust = document(documents[1]);
        var source = document(documents[2]);
        var grants = document(documents[3]);
        var target = JSON.treeToValue(document(documents[4]).at("/targets/0"), AuthorizedTarget.class);
        var snapshot = document(documents[5]);
        var raw = document(documents[6]);
        var command = JSON.treeToValue(raw, ExecutionCommand.class);
        command.validate(route(worker), command.key());
        assertTrue(target.authorizes(command));
        assertEquals(target.targetRef(), snapshot.path("targetRef").asText());
        assertEquals(target.roleArn(), source.at("/Statement/0/Resource").asText());
        assertTrue(trust.at("/Statement/0/Principal/AWS").asText().contains(":role/"));
        assertFalse(grants.path("Statement").isEmpty());
        assertEquals(worker.startsWith("lambda") ? 2 : 0, command.parameters().size());
        for (var field : List.of("roleArn", "externalIdRef", "resourceArn", "configuration", "credentialRef", "scenario")) {
            assertNull(raw.findValue(field));
        }
        assertEquals(target, Registration.read(Path.of(example(worker))).target());
        assertEquals(route(worker).jobType(), snapshot.get("jobType").asText());
    }

    private com.fasterxml.jackson.databind.JsonNode document(String section) throws Exception {
        return JSON.readTree("{\n" + section.substring(0, section.indexOf("\n}") + 2));
    }

    @Test
    void noArgumentsAsksOnlyForOneFileAndPreservesPathsWithSpaces() throws Exception {
        String filename = save(sample("batch").put("nodeId", "my-job").put("jobDefinitionVersion", 8));
        String trace = run("\"" + filename + "\"\n");
        assertTrue(trace.contains("Registration JSON file > "));
        assertTrue(trace.contains("my-job v8"));
        assertFalse(trace.contains("Which job"));
        assertFalse(run("", filename).contains("Registration JSON file > "));
        assertTrue(run(example("glue") + "\n", "--register").contains("Glue simulator"));
        assertTrue(run("", "--load", "60").contains("240 observations"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"batch", "ec2-ssm", "ecs", "lambda-sync", "lambda-async", "glue"})
    void emptyTemplatesAreRejectedAndFilledCopiesResolve(String worker) throws Exception {
        String extension = List.of("batch", "ec2-ssm", "ecs").contains(worker) ? ".blank.json" : ".json";
        String template = CLI.resolve("templates/" + worker + extension).toString();
        assertThrows(IllegalArgumentException.class, () -> run("", "--live", template));
        assertFalse(output.toString().contains("LIVE LOCAL"));
        var registration = Registration.read(Path.of(example(worker)));
        var trigger = registration.trigger();
        String payload = JSON.writeValueAsString(trigger);
        assertFalse(payload.contains("arn:") || payload.contains("scenario") || payload.contains("parameters"));
        var decoded = JSON.readValue(payload, Registration.Trigger.class);
        var stored = Registration.parse(JSON.writeValueAsBytes(registration.document()));
        assertEquals(registration, stored);
        var request = stored.resolve(decoded, new PrintStream(output));
        assertEquals(trigger.eventId(), request.causationId());
        assertEquals(trigger.jobRunId(), request.jobRunId());
        assertEquals("local", request.tenantId());
        assertEquals("simulator", request.targetRef());
        assertEquals(1, request.parameters().size());
        assertNotEquals(trigger.jobRunId(), registration.trigger().jobRunId());
        for (String field : List.of("tenantId", "applicationId", "nodeId", "jobType", "targetRef",
                "jobDefinitionVersion", "targetVersion")) {
            ObjectNode altered = JSON.valueToTree(trigger);
            var key = (ObjectNode) altered.get("registration");
            if (field.endsWith("Version")) key.put(field, 2);
            else key.put(field, "other");
            var mismatch = JSON.treeToValue(altered, Registration.Trigger.class);
            assertThrows(IllegalArgumentException.class, () -> stored.resolve(mismatch, System.out));
        }
    }

    @Test
    void invalidInputsDoNotStartAnything() {
        assertThrows(IllegalArgumentException.class, () -> run("", "--load", "0"));
        assertThrows(EOFException.class, () -> run("", "--aws"));
        assertThrows(IllegalArgumentException.class, () -> run("", "--aws", example("glue")));
        assertThrows(EOFException.class, () -> run("", "--offline"));
        assertThrows(java.io.IOException.class, () -> run("", temp.resolve("missing.json").toString()));
        assertThrows(IllegalArgumentException.class, () -> job.simulator(route("batch"), "unexpected"));
    }

    @Test
    void syntaxAndSizeChecksDoNotEchoInputs() {
        for (String invalid : List.of("{\"key\":\"sensitive\",", "{\"key\":\"sensitive\",\"key\":1}", "{} {}", " ".repeat(1048577))) {
            var error = assertThrows(java.io.IOException.class, () -> Registration.parse(invalid.getBytes(StandardCharsets.UTF_8)));
            assertFalse(error.getMessage().contains("sensitive"));
        }
    }

    @Test
    void validateBeforePublication() throws Exception {
        var batch = sample("batch");
        ((ObjectNode) batch.at("/aws")).put("roleArn", "arn:aws:iam::999999999999:role/other");
        reject(batch, "aws.roleArn");
        reject(sample("batch").put("schemaVersion", 2), "schemaVersion");
        reject(sample("batch").put("jobDefinitionVersion", 1.5), "jobDefinitionVersion");
        reject(sample("batch").put("targetVersion", "1"), "targetVersion");
        reject(sample("batch").put("jobType", "INVALID"), "jobType");
        reject(sample("batch").put("simulationScenario", "unknown"), "simulationScenario");
        reject(sample("batch").put("secretAccessKey", "sensitive"), "Unexpected");
        reject(sample("glue").set("aws", sample("batch").get("aws")), "Glue");
        var lambda = sample("lambda-async");
        ((ObjectNode) lambda.get("parameters")).put("businessDate", "2026-02-30");
        reject(lambda, "businessDate");
        var cfg = sample("lambda-async");
        ((ObjectNode) cfg.at("/aws/configuration")).remove("eventQueueArn");
        reject(cfg, "eventQueueArn");
        var ssm = sample("ec2-ssm");
        ((ObjectNode) ssm.at("/aws/configuration")).put("template", "other");
        reject(ssm, "template");
        var ecs = sample("ecs");
        ((ObjectNode) ecs.at("/aws/configuration")).putArray("requiredContainers").add("main").add("main");
        reject(ecs, "requiredContainers");
    }

    private void reject(ObjectNode doc, String reason) throws Exception {
        String filename = save(doc);
        var error = assertThrows(IllegalArgumentException.class, () -> run("", "--live", filename));
        assertTrue(error.getMessage().contains(reason), error.getMessage());
        assertFalse(error.getMessage().contains("sensitive"));
        assertFalse(output.toString().contains("LIVE LOCAL"));
    }

    @Test
    void probeChecksSequenceDuplicatesAndBounds() throws Exception {
        var route = route("batch");
        var request = job.simulator(route, "succeed");
        var events = simulate(request);
        var pending = new WorkerProbe.Pending(new PinnedAttempt(request, route));
        assertThrows(IllegalStateException.class, () -> pending.accept(route.observationTopic(), request.key(), events.getLast()));
        for (var event : events) {
            assertTrue(pending.accept(route.observationTopic(), request.key(), event));
            assertFalse(pending.accept(route.observationTopic(), request.key(), event));
        }
        assertEquals(4, pending.seen.size());
        assertThrows(IllegalArgumentException.class, () -> run("", "--probe", "batch", "100", "129"));
    }

    @Test
    @EnabledIfSystemProperty(named = "atlas.smoke", matches = "true")
    void traceLocalComposeThroughCoordinatorAndWorker() throws Exception {
        org.junit.jupiter.api.Assumptions.assumeTrue(
                "127.0.0.1:39092".equals(System.getenv().getOrDefault("ATLAS_SMOKE_KAFKA", "127.0.0.1:39092"))
                && "jdbc:postgresql://127.0.0.1:45432/".equals(System.getenv().getOrDefault(
                        "ATLAS_SMOKE_JDBC", "jdbc:postgresql://127.0.0.1:45432/")));
        String trace = run("", "--live", example("glue"));
        assertTrue(trace.contains("Looking up its versioned registration in PostgreSQL"));
        assertTrue(trace.contains("Resolved finance / reconciliation"));
        assertTrue(trace.contains("PUBLISHED " + INGRESS));
        assertTrue(trace.contains("PUBLISHED " + route("glue").commandTopic()));
        assertTrue(trace.contains("RECEIVED " + route("glue").observationTopic()));
        assertTrue(trace.contains("intake=TERMINAL_EVIDENCE"));
        assertTrue(trace.contains("Verified local-atlas-worker-aws-glue-v1"));
    }
}

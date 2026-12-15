package io.atlas.aws.integration;

import com.fasterxml.jackson.databind.node.ObjectNode;
import io.atlas.platform.contracts.ExecutionObservation;
import io.atlas.platform.contracts.WorkerRoute;
import io.atlas.platform.testkit.MockAtlas;
import java.sql.DriverManager;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import static org.junit.jupiter.api.Assertions.*;

/** Operates only on the dedicated local Compose project. Never enable against a shared broker. */
@EnabledIfSystemProperty(named = "atlas.member3.isolation", matches = "true")
class GlueBatchIsolationTest {
    private static final WorkerRoute GLUE = WorkerRoute.aws("glue", "GLUE_ETL_JOB");
    private static final WorkerRoute BATCH = WorkerRoute.aws("batch", "AWS_BATCH_JOB");
    private final Map<String, LinkedHashMap<String, ExecutionObservation>> events = new HashMap<>();
    private final Map<String, WorkerRoute> routes = new HashMap<>();

    @Test void recoverWhileOtherWorkerProgresses() throws Exception {
        try (var atlas = new MockAtlas("127.0.0.1:39092", List.of(GLUE, BATCH))) {
            var glue = command(atlas, GLUE);
            var batch = command(atlas, BATCH);
            compose("pause", "glue");
            try {
                atlas.send(GLUE, glue);
                atlas.send(BATCH, batch);
                atlas.send(BATCH, batch.deepCopy().put("eventId", UUID.randomUUID().toString()));
                await(atlas, batch);
                assertTrue(events.get(id(glue)).isEmpty());
            } finally {
                compose("unpause", "glue");
            }
            await(atlas, glue);
            compose("restart", "glue");
            atlas.send(GLUE, glue);
            atlas.send(BATCH, batch);
            var afterRestart = command(atlas, GLUE);
            atlas.send(GLUE, afterRestart);
            await(atlas, afterRestart);

            // A burst lets the worker commit terminal facts while Kafka cannot acknowledge the outbox.
            var burst = new java.util.ArrayList<ObjectNode>();
            for (int i = 0; i < 6; i++) {
                var request = command(atlas, BATCH);
                burst.add(request);
                atlas.send(BATCH, request);
            }
            var pending = new HashMap<String, String>();
            compose("pause", "kafka");
            try {
                var deadline = Instant.now().plusSeconds(20);
                while (pending.isEmpty() && Instant.now().isBefore(deadline)) {
                    Thread.sleep(500);
                    for (var request : burst) {
                        String event = pendingTerminal(id(request));
                        if (event != null) pending.put(id(request), event);
                    }
                }
                assertFalse(pending.isEmpty(), "Expected an unpublished terminal observation");
            } finally {
                compose("unpause", "kafka");
            }
            for (var request : burst) await(atlas, request);
            pending.forEach((attempt, event) -> assertTrue(events.get(attempt).containsKey(event)));
            for (var entry : events.entrySet()) {
                var observations = List.copyOf(entry.getValue().values());
                assertEquals(List.of("SUBMITTING", "SUBMITTED", "RUNNING", "SUCCEEDED"),
                        observations.stream().map(ExecutionObservation::executionStatus).toList());
                assertEquals(List.of(1L, 2L, 3L, 4L),
                        observations.stream().map(ExecutionObservation::observationSequence).toList());
                var nativeId = observations.get(1).nativeExecutionId();
                assertNotNull(nativeId);
                assertTrue(observations.subList(1, 4).stream().allMatch(e -> nativeId.equals(e.nativeExecutionId())));
            }
            assertDatabaseBoundary("glue", "batch", id(glue), id(batch));
            assertDatabaseBoundary("batch", "glue", id(batch), id(glue));
        }
    }

    private ObjectNode command(MockAtlas atlas, WorkerRoute route) {
        var request = atlas.command(route, "succeed");
        routes.put(id(request), route);
        events.put(id(request), new LinkedHashMap<>());
        return request;
    }

    private String id(ObjectNode request) { return request.path("attemptId").asText(); }

    private void await(MockAtlas atlas, ObjectNode request) {
        Instant deadline = Instant.now().plusSeconds(90);
        while (events.get(id(request)).size() < 4 && Instant.now().isBefore(deadline)) {
            for (var record : atlas.poll(Duration.ofMillis(300))) {
                var observation = record.observation();
                var route = routes.get(observation.attemptId());
                if (route == null) continue;
                assertEquals(route.workerId(), observation.workerId());
                assertEquals(route.observationTopic(), record.topic());
                assertEquals("local:" + observation.jobRunId(), record.key());
                var previous = events.get(observation.attemptId()).putIfAbsent(observation.eventId(), observation);
                if (previous != null) assertEquals(previous, observation);
            }
        }
        assertEquals(4, events.get(id(request)).size(), id(request));
    }

    private java.sql.Connection database(String worker) throws Exception {
        return DriverManager.getConnection("jdbc:postgresql://127.0.0.1:45432/atlas_" + worker,
                "atlas_" + worker, "local_" + worker);
    }

    private String pendingTerminal(String attempt) throws Exception {
        try (var db = database("batch"); var sql = db.prepareStatement("""
                SELECT o.event_id FROM observation_outbox o JOIN attempt_intent a ON o.attempt_id = a.id
                WHERE a.attempt_id = ? AND o.sequence = 4 AND o.published_at IS NULL
                """)) {
            sql.setString(1, attempt);
            try (var rows = sql.executeQuery()) { return rows.next() ? rows.getString(1) : null; }
        }
    }

    private void assertDatabaseBoundary(String worker, String other, String ownId, String otherId) throws Exception {
        try (var db = database(worker); var sql = db.prepareStatement("""
                SELECT has_database_privilege(current_user, ?, 'CONNECT'),
                       count(*) FILTER (WHERE attempt_id = ?), count(*) FILTER (WHERE attempt_id = ?)
                FROM attempt_intent
                """)) {
            sql.setString(1, "atlas_" + other);
            sql.setString(2, ownId);
            sql.setString(3, otherId);
            try (var rows = sql.executeQuery()) {
                assertTrue(rows.next());
                assertFalse(rows.getBoolean(1));
                assertEquals(1, rows.getInt(2));
                assertEquals(0, rows.getInt(3));
            }
        }
    }

    private void compose(String action, String service) throws Exception {
        var process = new ProcessBuilder("docker", "compose", "-p", "atlas-member3", "-f",
                "../compose/compose.yaml", action, service).inheritIO().start();
        assertTrue(process.waitFor(60, TimeUnit.SECONDS));
        assertEquals(0, process.exitValue());
    }
}

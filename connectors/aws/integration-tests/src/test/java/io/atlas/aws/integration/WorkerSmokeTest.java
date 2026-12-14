package io.atlas.aws.integration;

import com.fasterxml.jackson.databind.node.ObjectNode;
import io.atlas.platform.contracts.ExecutionObservation;
import io.atlas.platform.contracts.WorkerRoute;
import io.atlas.platform.testkit.MockAtlas;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import static org.junit.jupiter.api.Assertions.*;

@EnabledIfSystemProperty(named = "atlas.smoke", matches = "true")
class WorkerSmokeTest {
    private record Scenario(WorkerRoute route, ObjectNode command, List<String> statuses) {
        String attemptId() {
            return command.path("attemptId").asText();
        }
    }

    @Test
    void independentWorkersReportOrderedEvidence() throws Exception {
        var glue = WorkerRoute.aws("glue", "GLUE_ETL_JOB");
        var batch = WorkerRoute.aws("batch", "AWS_BATCH_JOB");
        String broker = System.getenv().getOrDefault("ATLAS_SMOKE_KAFKA", "127.0.0.1:39092");

        try (var atlas = new MockAtlas(broker, List.of(glue, batch))) {
            var success = new Scenario(glue, atlas.command(glue, "succeed"),
                    List.of("SUBMITTING", "SUBMITTED", "RUNNING", "SUCCEEDED"));
            var failure = new Scenario(batch, atlas.command(batch, "fail"),
                    List.of("SUBMITTING", "SUBMITTED", "RUNNING", "FAILED"));
            var uncertain = new Scenario(glue, atlas.command(glue, "uncertain"),
                    List.of("SUBMITTING", "UNKNOWN"));
            var cancelled = new Scenario(batch, atlas.command(batch, "succeed"),
                    List.of("SUBMITTING", "CANCELLED"));
            for (Scenario scenario : List.of(success, failure, uncertain)) {
                atlas.send(scenario.route(), scenario.command());
            }
            atlas.send(glue, success.command());
            atlas.send(glue, success.command().deepCopy().put("eventId", UUID.randomUUID().toString()));
            atlas.send(batch, atlas.cancel(cancelled.command()));
            atlas.send(batch, cancelled.command());
            var misrouted = atlas.command(glue, "succeed");
            atlas.send(batch, misrouted);

            var expected = new HashMap<String, Scenario>();
            for (Scenario scenario : List.of(success, failure, uncertain, cancelled)) {
                expected.put(scenario.attemptId(), scenario);
            }
            var results = new HashMap<String, LinkedHashMap<String, ExecutionObservation>>();
            int expectedCount = expected.values().stream().mapToInt(s -> s.statuses().size()).sum();
            Instant deadline = Instant.now().plusSeconds(90);
            boolean complete = false;
            while (Instant.now().isBefore(deadline)) {
                for (var record : atlas.poll(Duration.ofMillis(250))) {
                    var observation = record.observation();
                    assertNotEquals(misrouted.path("attemptId").asText(), observation.attemptId(),
                            "Worker admitted a different worker's command");
                    Scenario scenario = expected.get(observation.attemptId());
                    if (scenario == null) {
                        continue;
                    }
                    assertEquals(scenario.route().observationTopic(), record.topic());
                    assertEquals(scenario.route().workerId(), observation.workerId());
                    assertEquals("local:" + observation.jobRunId(), record.key());
                    results.computeIfAbsent(scenario.attemptId(), ignored -> new LinkedHashMap<>())
                            .putIfAbsent(observation.eventId(), observation);
                }
                if (!complete && results.values().stream().mapToInt(java.util.Map::size).sum() >= expectedCount) {
                    complete = true;
                    deadline = Instant.now().plusSeconds(3);
                }
            }

            for (Scenario scenario : expected.values()) {
                var events = List.copyOf(results.getOrDefault(scenario.attemptId(), new LinkedHashMap<>()).values());
                assertEquals(scenario.statuses(), events.stream().map(ExecutionObservation::executionStatus).toList());
                for (int i = 0; i < events.size(); i++) {
                    assertEquals(i + 1L, events.get(i).observationSequence());
                }
                if (scenario.statuses().contains("SUBMITTED")) {
                    assertNotNull(events.get(1).nativeExecutionId());
                    assertTrue(events.subList(1, events.size()).stream()
                            .allMatch(event -> events.get(1).nativeExecutionId().equals(event.nativeExecutionId())));
                }
            }
            assertNotEquals(List.copyOf(results.get(success.attemptId()).values()).get(1).nativeExecutionId(),
                    List.copyOf(results.get(failure.attemptId()).values()).get(1).nativeExecutionId());
        }
    }
}

package io.atlas.platform.routing;

import io.atlas.platform.contracts.ContractJson;
import io.atlas.platform.contracts.ExecutionCommand;
import io.atlas.platform.contracts.ExecutionObservation;
import io.atlas.platform.contracts.WorkerRoute;
import java.io.IOException;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class PinnedAttemptTest {

    @Test
    void routesControlToSameWorkerAndRejectsWrongObservationSource() throws IOException {
        var route = WorkerRoute.aws("glue", "GLUE_ETL_JOB");
        var batch = WorkerRoute.aws("batch", "AWS_BATCH_JOB");
        var request = fixture("execution-requested", ExecutionCommand.class);
        var cancel = fixture("execution-control-requested", ExecutionCommand.class);
        var outcome = fixture("execution-observed", ExecutionObservation.class);
        var binding = new PinnedAttempt(request, route);

        assertEquals(route.commandTopic(), binding.commandDestination(cancel));
        assertTrue(binding.matchesObservation(route.observationTopic(), request.key(), outcome));
        assertFalse(binding.matchesObservation(batch.observationTopic(), request.key(), outcome));
        assertFalse(binding.matchesObservation(route.observationTopic(), "outside:job-1", outcome));
        assertThrows(IllegalArgumentException.class, () -> new PinnedAttempt(request, batch));
    }

    private static <T> T fixture(String name, Class<T> type) throws IOException {
        try (var bytes = PinnedAttemptTest.class.getResourceAsStream("/fixtures/" + name + ".v1.json")) {
            return ContractJson.mapper().readValue(bytes, type);
        }
    }
}

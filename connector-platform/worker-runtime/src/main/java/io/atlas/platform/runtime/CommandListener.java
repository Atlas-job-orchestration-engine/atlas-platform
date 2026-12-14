package io.atlas.platform.runtime;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.atlas.platform.contracts.ContractJson;
import io.atlas.platform.contracts.ExecutionCommand;
import io.atlas.platform.contracts.WorkerRoute;
import java.nio.charset.StandardCharsets;
import java.util.Set;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;

final class CommandListener {
    private static final int MAX_BYTES = 32 * 1024;
    private static final Set<String> SCENARIOS = Set.of("succeed", "fail", "reject", "uncertain");
    private final ObjectMapper mapper = ContractJson.mapper();
    private final WorkerLedger ledger;
    private final WorkerRoute route;

    CommandListener(WorkerLedger ledger, WorkerRoute route, @Value("${atlas.simulator-enabled}") boolean enabled) {
        if (!enabled) {
            throw new IllegalStateException("This worker assembly requires explicit simulator mode");
        }
        this.ledger = ledger;
        this.route = route;
    }

    @KafkaListener(topics = "${atlas.worker.command-topic}")
    void receive(ConsumerRecord<String, String> record, Acknowledgment acknowledgment) {
        try {
            String payload = record.value();
            if (payload == null || payload.getBytes(StandardCharsets.UTF_8).length > MAX_BYTES) {
                throw new IllegalArgumentException("COMMAND_SIZE_OR_EMPTY");
            }
            JsonNode raw = mapper.readTree(payload);
            if (raw == null || !raw.isObject() || !timestampsAreText(raw)) {
                throw new IllegalArgumentException("INVALID_ENVELOPE");
            }
            ExecutionCommand command = mapper.treeToValue(raw, ExecutionCommand.class);
            command.validate(route, record.key());
            if (!"local".equals(command.tenantId()) || !"mock-atlas".equals(command.applicationId())
                    || !"simulator".equals(command.targetRef()) || command.targetVersion() != 1) {
                throw new IllegalArgumentException("UNKNOWN_SIMULATOR_TARGET");
            }
            if (command.requestsExecution()) {
                JsonNode scenario = command.parameters().path("scenario");
                if (command.parameters().size() > (scenario.isMissingNode() ? 0 : 1)
                        || (!scenario.isMissingNode() && (!scenario.isTextual() || !SCENARIOS.contains(scenario.asText())))) {
                    throw new IllegalArgumentException("INVALID_SIMULATOR_PARAMETERS");
                }
            }
            ledger.stage(record, raw, command);
        } catch (JsonProcessingException error) {
            ledger.quarantine(record, "MALFORMED_JSON");
        } catch (IllegalArgumentException error) {
            ledger.quarantine(record, error.getMessage());
        }
        acknowledgment.acknowledge();
    }

    private boolean timestampsAreText(JsonNode raw) {
        return raw.path("occurredAt").isTextual()
                && (!ExecutionCommand.REQUEST.equals(raw.path("eventType").asText())
                    || raw.path("submissionDeadlineAt").isTextual());
    }
}

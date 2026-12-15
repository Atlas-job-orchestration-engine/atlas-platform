package io.atlas.aws.batch;

import com.fasterxml.jackson.databind.node.ObjectNode;
import io.atlas.platform.contracts.AuthorizedTarget;
import io.atlas.platform.contracts.ContractJson;
import io.atlas.platform.contracts.ExecutionCommand;
import io.atlas.platform.contracts.NativeAdapter.Attempt;
import io.atlas.platform.contracts.ScopedNativeIdentity;
import java.nio.file.Path;
import java.time.Instant;
import java.util.UUID;

final class Fixture {
    static final com.fasterxml.jackson.databind.ObjectMapper JSON = ContractJson.mapper();
    static final String ID = "44444444-4444-4444-8444-444444444444";
    final String token = UUID.randomUUID().toString();
    final ObjectNode binding;
    final ObjectNode command;
    final Instant dispatched = Instant.now();

    Fixture() throws Exception {
        binding = (ObjectNode) JSON.readTree(Path.of("fixtures/registry.v1.json").toFile()).at("/targets/0");
        command = (ObjectNode) JSON.readTree(Path.of("fixtures/request.v1.json").toFile());
        command.put("occurredAt", dispatched.toString()).put("submissionDeadlineAt", dispatched.plusSeconds(600).toString())
                .put("attemptId", token).put("jobRunId", token).put("idempotencyKey", "finance:" + token + ":1");
    }

    AuthorizedTarget target() throws Exception {
        return JSON.treeToValue(binding, AuthorizedTarget.class);
    }

    Attempt<BatchAdapter.Parameters> attempt(String id) throws Exception {
        var t = target();
        return new Attempt<>(JSON.treeToValue(command, ExecutionCommand.class), t, new BatchAdapter.Parameters(),
                token, dispatched, id == null ? null : new ScopedNativeIdentity(t.accountId(), t.region(), t.resourceArn(), id),
                id == null ? "PENDING" : "SUBMITTED");
    }
}

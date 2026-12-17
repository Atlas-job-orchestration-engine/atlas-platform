package io.atlas.platform.testkit;

import io.atlas.platform.contracts.ContractJson;
import io.atlas.platform.contracts.ExecutionCommand;
import io.atlas.platform.contracts.NativeExecutionAdapter;
import io.atlas.platform.contracts.NativeObservationAdapter;

public final class SimulatedProvider implements NativeExecutionAdapter, NativeObservationAdapter {
    @Override
    public Submission submit(ExecutionCommand command) {
        return switch (scenario(command)) {
            case "reject" -> new Submission(Disposition.REJECTED, null, null, "SIMULATED_REJECTION");
            case "uncertain" -> new Submission(Disposition.UNCERTAIN, null, null, "SIMULATED_LOST_RESPONSE");
            default -> {
                String nativeId = "sim-" + ContractJson.digest(command.route().workerId() + ":" + command.key()
                        + ":" + command.attemptId());
                yield new Submission(Disposition.ACKNOWLEDGED, nativeId, "SUBMITTED", nativeId);
            }
        };
    }

    @Override
    public Result observe(ExecutionCommand command, String nativeId, String lastStatus, boolean cancelRequested) {
        if (cancelRequested) {
            return new Result(Status.CANCELLED, "CANCELLED", nativeId);
        }
        if ("SUBMITTED".equals(lastStatus)) {
            return new Result(Status.RUNNING, "RUNNING", nativeId);
        }
        Status status = "fail".equals(scenario(command)) ? Status.FAILED : Status.SUCCEEDED;
        return new Result(status, status.name(), nativeId);
    }

    private static String scenario(ExecutionCommand command) {
        return command.parameters().path("scenario").asText("succeed");
    }
}

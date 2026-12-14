package io.atlas.platform.contracts;

public record WorkerRoute(
        String workerId, String jobType, int routeVersion, String commandTopic, String observationTopic
) {
    public static WorkerRoute aws(String workerName, String jobType) {
        return new WorkerRoute("aws-" + workerName, jobType, 1,
                "atlas.execution.command.aws." + workerName + ".v1",
                "atlas.execution.observed.aws." + workerName + ".v1");
    }
}

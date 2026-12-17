package io.atlas.platform.contracts;

public record WorkerRoute(
        String workerId, String jobType, int routeVersion, String commandTopic, String observationTopic
) {
    public static WorkerRoute aws(String workerName, String jobType) {
        WorkerRoute route = RouteCatalog.aws("aws-" + workerName).route();
        if (!route.jobType().equals(jobType)) {
            throw new IllegalArgumentException("WORKER_JOB_TYPE_MISMATCH");
        }
        return route;
    }
}

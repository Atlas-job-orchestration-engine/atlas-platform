package io.atlas.platform.contracts;

public interface NativeObservationAdapter {
    Result observe(ExecutionCommand command, String nativeId, String lastStatus, boolean cancelRequested);

    enum Status { RUNNING, SUCCEEDED, FAILED, CANCELLED, TIMED_OUT, UNKNOWN }

    record Result(Status status, String nativeStatus, String evidenceRef) {
        public Result {
            if (status == null || evidenceRef == null || evidenceRef.isBlank()) {
                throw new IllegalArgumentException("Observation requires status and evidence");
            }
        }
    }
}

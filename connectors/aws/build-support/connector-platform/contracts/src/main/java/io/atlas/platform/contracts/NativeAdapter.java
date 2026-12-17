package io.atlas.platform.contracts;

import com.fasterxml.jackson.databind.JsonNode;
import io.atlas.platform.contracts.ExecutionObservation.Evidence;
import io.atlas.platform.contracts.NativeExecutionAdapter.Disposition;
import io.atlas.platform.contracts.NativeObservationAdapter.Status;
import java.time.Instant;
import java.util.Objects;

/** Native ports. All methods except local validation run outside the worker's database transaction. */
public interface NativeAdapter<P> {
    void validateTarget(AuthorizedTarget target);

    P parameters(AuthorizedTarget target, JsonNode parameters);

    Receipt submit(Attempt<P> attempt);

    /** Event-driven workers read provider status only on a notification or explicit control. */
    default boolean eventDriven() {
        return false;
    }

    default Outcome observe(Attempt<P> attempt) {
        return Outcome.unsupported();
    }

    default Outcome reconcile(Attempt<P> attempt) {
        return Outcome.unsupported();
    }

    default Outcome cancel(Attempt<P> attempt) {
        return Outcome.unsupported();
    }

    record Attempt<P>(ExecutionCommand command, AuthorizedTarget target, P parameters, String correlationToken,
                      Instant dispatchedAt, ScopedNativeIdentity identity, String state) {}

    private static boolean safeStatus(String value) {
        return value == null || value.matches("[A-Za-z0-9_.:-]{1,128}");
    }

    record Receipt(Disposition disposition, ScopedNativeIdentity identity, String nativeStatus, Evidence evidence,
                   Outcome terminal) {
        public Receipt {
            Objects.requireNonNull(disposition);
            Objects.requireNonNull(evidence);
            if (!safeStatus(nativeStatus) || (disposition == Disposition.ACKNOWLEDGED) != (identity != null)
                    || terminal != null && (disposition != Disposition.ACKNOWLEDGED
                            || terminal.kind() != OutcomeKind.EVIDENCE || !terminal.isTerminal()
                            || !identity.equals(terminal.identity()))) {
                throw new IllegalArgumentException("INVALID_SUBMISSION_RECEIPT");
            }
        }
    }

    enum OutcomeKind { EVIDENCE, NO_CHANGE, UNAVAILABLE, UNSUPPORTED }

    record Outcome(OutcomeKind kind, Status status, ScopedNativeIdentity identity, String nativeStatus,
                   Evidence evidence) {
        public Outcome {
            Objects.requireNonNull(kind);
            if (!safeStatus(nativeStatus) || kind == OutcomeKind.EVIDENCE && (status == null || identity == null || evidence == null
                    || status == Status.UNKNOWN)
                    || kind != OutcomeKind.EVIDENCE && (status != null || identity != null || nativeStatus != null
                            || evidence != null)) {
                throw new IllegalArgumentException("INVALID_NATIVE_OUTCOME");
            }
        }

        public boolean isTerminal() {
            return status != null && status != Status.RUNNING && status != Status.UNKNOWN;
        }

        public static Outcome unsupported() {
            return new Outcome(OutcomeKind.UNSUPPORTED, null, null, null, null);
        }

        public static Outcome noChange() {
            return new Outcome(OutcomeKind.NO_CHANGE, null, null, null, null);
        }

        public static Outcome unavailable() {
            return new Outcome(OutcomeKind.UNAVAILABLE, null, null, null, null);
        }
    }
}

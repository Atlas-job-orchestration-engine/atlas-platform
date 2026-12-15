package io.atlas.platform.runtime;

import io.atlas.platform.contracts.NativeAdapter;
import io.atlas.platform.contracts.NativeExecutionAdapter;
import io.atlas.platform.contracts.ExecutionObservation.Evidence;
import java.util.function.Supplier;
import org.springframework.beans.factory.ObjectProvider;
import io.atlas.platform.contracts.NativeObservationAdapter;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;

final class WorkerTasks {
    private static final Logger LOG = LoggerFactory.getLogger(WorkerTasks.class);
    private final WorkerLedger ledger;
    private final NativeExecutionAdapter execution;
    private final NativeObservationAdapter observation;
    private final NativeAdapter<?> nativeAdapter;
    private final KafkaTemplate<String, String> kafka;

    WorkerTasks(WorkerLedger ledger, ObjectProvider<NativeExecutionAdapter> execution,
            ObjectProvider<NativeObservationAdapter> observation, ObjectProvider<NativeAdapter<?>> nativeAdapter,
            KafkaTemplate<String, String> kafka) {
        this.ledger = ledger;
        this.execution = execution.getIfAvailable();
        this.observation = observation.getIfAvailable();
        this.nativeAdapter = nativeAdapter.getIfAvailable();
        this.kafka = kafka;
    }

    @Scheduled(fixedDelay = 200)
    void advance() {
        ledger.claim(nativeAdapter != null, true).ifPresent(attempt -> {
            if (!"PENDING".equals(attempt.state())) {
                ledger.recordObservation(attempt, observation.observe(
                        attempt.command(), attempt.nativeId(), attempt.state(), attempt.cancelRequested()));
            } else if (ledger.beginSubmission(attempt)) {
                if (nativeAdapter == null) {
                    ledger.recordSubmission(attempt, execution.submit(attempt.command()));
                } else {
                    submitNative(nativeAdapter, attempt);
                }
            }
        });
    }

    private <P> void submitNative(NativeAdapter<P> adapter, WorkerLedger.Attempt attempt) {
        var receipt = providerCall(() -> adapter.submit(resolve(adapter, attempt)), new NativeAdapter.Receipt(
                NativeExecutionAdapter.Disposition.UNCERTAIN, null, null,
                new Evidence("WORKER_LEDGER", "NATIVE_SUBMIT_RESULT_UNAVAILABLE"), null));
        ledger.recordNativeSubmission(attempt, receipt);
    }

    @Scheduled(fixedDelay = 250)
    void observeNative() {
        if (nativeAdapter != null) {
            ledger.claim(true, false, nativeAdapter.eventDriven())
                    .ifPresent(attempt -> observeNative(nativeAdapter, attempt));
        }
    }

    private <P> void observeNative(NativeAdapter<P> adapter, WorkerLedger.Attempt attempt) {
        var result = providerCall(() -> {
            var resolved = resolve(adapter, attempt);
            if (attempt.control() != null) {
                return "CANCEL".equals(attempt.control().action()) ? adapter.cancel(resolved) : adapter.reconcile(resolved);
            }
            // Buffered notifications have already been consumed in claim(). A silent event
            // source can only establish uncertainty, never authorize a status API call.
            if (adapter.eventDriven()) return NativeAdapter.Outcome.unavailable();
            return "UNKNOWN".equals(attempt.state()) ? adapter.reconcile(resolved) : adapter.observe(resolved);
        }, NativeAdapter.Outcome.unavailable());
        ledger.recordNativeOutcome(attempt, result, attempt.control() != null);
    }

    private <P> NativeAdapter.Attempt<P> resolve(NativeAdapter<P> adapter, WorkerLedger.Attempt attempt) {
        return new NativeAdapter.Attempt<>(attempt.command(), attempt.target(),
                adapter.parameters(attempt.target(), attempt.command().parameters()), attempt.correlationToken(),
                attempt.dispatchedAt(), attempt.identity(), attempt.state());
    }

    private <T> T providerCall(Supplier<T> operation, T unavailable) {
        try {
            return java.util.Objects.requireNonNull(operation.get());
        } catch (RuntimeException error) {
            LOG.warn("Native adapter operation unavailable ({})", error.getClass().getSimpleName());
            return unavailable;
        }
    }

    @Scheduled(fixedDelay = 200)
    void relay() {
        ledger.claimOutbound().ifPresent(message -> {
            try {
                kafka.send(message.topic(), message.key(), message.payload()).get(5, TimeUnit.SECONDS);
                ledger.markPublished(message);
            } catch (InterruptedException error) {
                Thread.currentThread().interrupt();
            } catch (ExecutionException | TimeoutException | org.apache.kafka.common.KafkaException error) {
                LOG.warn("Observation delivery pending for outbox entry {} ({})", message.id(),
                        error.getClass().getSimpleName());
            }
        });
    }
}

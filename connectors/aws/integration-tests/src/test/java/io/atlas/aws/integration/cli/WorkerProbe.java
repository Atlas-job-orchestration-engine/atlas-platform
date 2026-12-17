package io.atlas.aws.integration.cli;

import io.atlas.platform.contracts.ExecutionObservation;
import io.atlas.platform.contracts.WorkerRoute;
import io.atlas.platform.routing.PinnedAttempt;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;

import java.io.PrintStream;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static io.atlas.aws.integration.cli.AtlasCli.*;

/** Closed-loop worker measurement on local Compose. Skips the test router and coordinator. */
final class WorkerProbe {
    static final class Pending {
        final PinnedAttempt pin;
        final long start = System.nanoTime();
        final ArrayList<ExecutionObservation> seen = new ArrayList<>(4);

        Pending(PinnedAttempt pin) {
            this.pin = pin;
        }

        boolean accept(String topic, String key, ExecutionObservation event) {
            var request = pin.request();
            if (!pin.matchesObservation(topic, key, event) || !request.eventId().equals(event.causationId())
                    || !request.correlationId().equals(event.correlationId())) {
                throw new IllegalStateException("Observation binding changed");
            }
            if (seen.contains(event)) return false;
            int index = seen.size();
            if (index >= 4 || event.observationSequence() != index + 1
                    || !expected(request).get(index).equals(event.executionStatus())
                    || seen.stream().anyMatch(prior -> prior.eventId().equals(event.eventId()))
                    || !(index == 0 ? "WORKER_LEDGER" : "SIMULATOR").equals(event.evidence().source())
                    || index > 0 && (event.nativeExecutionId() == null || !event.nativeExecutionId().startsWith("sim-"))
                    || index > 1 && !seen.get(1).nativeExecutionId().equals(event.nativeExecutionId())) {
                throw new IllegalStateException("Unexpected evidence for " + request.attemptId() + " at #" + event.observationSequence());
            }
            seen.add(event);
            return true;
        }
    }

    static void run(WorkerRoute route, int count, int window, PrintStream out) throws Exception {
        if (count < 1 || count > 1_000_000 || window < 1 || window > 128) {
            throw new IllegalArgumentException("Use 1..1000000 jobs and an in-flight window of 1..128");
        }
        var job = new Job("local-worker-probe", 1, "STANDARD", 600);
        var pending = new HashMap<String, Pending>();
        long[] latency = new long[count];
        int sent = 0, done = 0, duplicates = 0;
        out.printf("LOCAL worker probe | %s -> %s | %d jobs | up to %d in flight | simulator only%n",
                route.commandTopic(), route.observationTopic(), count, window);
        try (var producer = LiveTrace.producer(); var observer = LiveTrace.observer()) {
            LiveTrace.follow(observer, route);
            long start = System.nanoTime();
            while (done < count) {
                var sends = new ArrayList<Future<RecordMetadata>>();
                while (sent < count && pending.size() < window) {
                    var request = job.simulator(route, "succeed");
                    var pin = new PinnedAttempt(request, route);
                    pending.put(request.key(), new Pending(pin));
                    sends.add(producer.send(new ProducerRecord<>(pin.commandDestination(request),
                            request.key(), JSON.writeValueAsString(request))));
                    sent++;
                }
                for (var send : sends) send.get(20, TimeUnit.SECONDS);
                for (var record : observer.poll(Duration.ofMillis(250))) {
                    var current = pending.get(record.key());
                    if (current == null) continue;
                    var event = JSON.readValue(record.value(), ExecutionObservation.class);
                    if (!current.accept(record.topic(), record.key(), event)) {
                        duplicates++;
                    } else if (current.seen.size() == 4) {
                        latency[done++] = System.nanoTime() - current.start;
                        pending.remove(record.key());
                        if (done % 100 == 0) out.printf("Completed %d of %d%n", done, count);
                    }
                }
                for (var attempt : pending.values()) {
                    if (System.nanoTime() - attempt.start > Duration.ofMinutes(5).toNanos()) {
                        throw new IllegalStateException("No complete sequence within 5 minutes for " + attempt.pin.request().attemptId());
                    }
                }
            }
            double seconds = (System.nanoTime() - start) / 1e9;
            Arrays.sort(latency);
            out.printf("Completed %d jobs, %d unique observations, %d in-flight duplicates in %.2f s | %.2f jobs/s | %.2f observations/s%n",
                    done, done * 4, duplicates, seconds, done / seconds, done * 4 / seconds);
            out.printf("Command to terminal evidence (ms) p50=%d p95=%d p99=%d max=%d%n",
                    percentile(latency, 50), percentile(latency, 95), percentile(latency, 99), percentile(latency, 100));
        } finally {
            if (done < count) out.printf("INCOMPLETE | queued for send %d | completed %d | outstanding %d%n", sent, done, pending.size());
        }
    }

    private static long percentile(long[] sorted, int percentile) {
        return TimeUnit.NANOSECONDS.toMillis(sorted[(int) Math.ceil(sorted.length * percentile / 100.0) - 1]);
    }
}

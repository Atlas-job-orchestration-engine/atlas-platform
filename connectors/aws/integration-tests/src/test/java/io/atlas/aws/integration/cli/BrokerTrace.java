package io.atlas.aws.integration.cli;

import io.atlas.platform.contracts.ExecutionCommand;
import io.atlas.platform.contracts.ExecutionObservation;
import io.atlas.platform.contracts.WorkerRoute;
import io.atlas.platform.routing.PinnedAttempt;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

import java.io.PrintStream;
import java.time.Duration;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

import static io.atlas.aws.integration.cli.AtlasCli.JSON;

final class BrokerTrace {
    private static final Set<String> TERMINAL = Set.of("SUCCEEDED", "FAILED", "CANCELLED", "TIMED_OUT");

    static void run(Registration registration, boolean nativeWorker, boolean demo, PrintStream out) throws Exception {
        var options = options(System.getenv());
        var timeout = observationTimeout(System.getenv("ATLAS_KAFKA_WAIT_SECONDS"), nativeWorker);
        var trigger = registration.trigger();
        var request = nativeWorker ? registration.nativeRequest(trigger, out) : registration.resolve(trigger, out);
        var route = registration.route();
        if (demo) {
            route = new WorkerRoute(route.workerId(), route.jobType(), route.routeVersion(),
                    "atlas.test.msk.command.v1", "atlas.test.msk.observed.v1");
        }
        var pin = new PinnedAttempt(request, route);
        var producerOptions = new HashMap<>(options);
        producerOptions.put("acks", "all");
        producerOptions.put("enable.idempotence", true);
        producerOptions.put("max.block.ms", 15000);
        producerOptions.put("delivery.timeout.ms", 15000);
        try (var producer = new KafkaProducer<>(producerOptions, new StringSerializer(), new StringSerializer());
             var observer = observer(options)) {
            // Save each end offset before publishing so a fast reply is still visible.
            LiveTrace.follow(observer, route);
            out.printf("Sending jobRunId=%s attemptId=%s eventId=%s%n", request.jobRunId(), request.attemptId(), request.eventId());
            var command = LiveTrace.publish(producer, pin.commandDestination(request), request.key(),
                    JSON.writeValueAsString(request), out);
            if (demo) {
                out.println("DEMO | Reading the Kafka command and generating simulated observations on the demo topic.");
                try (var worker = observer(options)) {
                    var received = LiveTrace.receive(worker, command, request.key(), request, ExecutionCommand.class);
                    for (var observation : AtlasCli.simulate(received)) {
                        LiveTrace.publish(producer, route.observationTopic(), received.key(), JSON.writeValueAsString(observation), out);
                    }
                }
            }
            observe(observer, pin, timeout, out);
        }
    }

    static Map<String, Object> options(Map<String, String> environment) {
        var bootstrap = environment.getOrDefault("ATLAS_KAFKA_BOOTSTRAP_SERVERS", "").trim();
        if (bootstrap.isEmpty()) throw new IllegalArgumentException("Set ATLAS_KAFKA_BOOTSTRAP_SERVERS to the broker addresses.");
        var options = new HashMap<String, Object>();
        options.put("bootstrap.servers", bootstrap);
        options.put("default.api.timeout.ms", 15000);
        options.put("request.timeout.ms", 10000);
        switch (environment.getOrDefault("ATLAS_KAFKA_AUTH", "iam")) {
            case "iam" -> {
                options.put("security.protocol", "SASL_SSL");
                options.put("sasl.mechanism", "AWS_MSK_IAM");
                options.put("sasl.jaas.config", "software.amazon.msk.auth.iam.IAMLoginModule required;");
                options.put("sasl.client.callback.handler.class", "software.amazon.msk.auth.iam.IAMClientCallbackHandler");
            }
            case "plaintext" -> options.put("security.protocol", "PLAINTEXT");
            default -> throw new IllegalArgumentException("ATLAS_KAFKA_AUTH must be iam or plaintext.");
        }
        return options;
    }

    private static Duration observationTimeout(String configured, boolean nativeWorker) {
        int seconds = configured == null ? (nativeWorker ? 900 : 90) : Integer.parseInt(configured);
        if (seconds < 1 || seconds > 3600) throw new IllegalArgumentException("ATLAS_KAFKA_WAIT_SECONDS must be 1–3600.");
        return Duration.ofSeconds(seconds);
    }

    private static KafkaConsumer<String, String> observer(Map<String, Object> options) {
        var consumerOptions = new HashMap<>(options);
        consumerOptions.put("enable.auto.commit", false);
        consumerOptions.put("allow.auto.create.topics", false);
        consumerOptions.put("auto.offset.reset", "none");
        return new KafkaConsumer<>(consumerOptions, new StringDeserializer(), new StringDeserializer());
    }

    private static void observe(KafkaConsumer<String, String> observer, PinnedAttempt pin,
                                Duration timeout, PrintStream out) throws Exception {
        var request = pin.request();
        var seen = new HashSet<String>();
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            for (var record : observer.poll(Duration.ofMillis(250))) {
                if (!request.key().equals(record.key()) || record.value() == null) continue;
                var tree = JSON.readTree(record.value());
                if (tree == null || !request.attemptId().equals(tree.path("attemptId").textValue())) continue;
                var event = JSON.treeToValue(tree, ExecutionObservation.class);
                if (!pin.matchesObservation(record.topic(), record.key(), event)
                        || !request.correlationId().equals(event.correlationId())
                        || !request.eventId().equals(event.causationId()) || event.eventId() == null) {
                    throw new IllegalStateException("Observation does not match the published command.");
                }
                if (!seen.add(event.eventId())) continue;
                out.printf("RECEIVED %s partition=%d offset=%d key=%s | #%d %s%n%s%n", record.topic(),
                        record.partition(), record.offset(), record.key(), event.observationSequence(),
                        event.executionStatus(), record.value());
                if (TERMINAL.contains(event.executionStatus())) return;
                if ("UNKNOWN".equals(event.executionStatus())) {
                    out.println("This attempt needs reconciliation before another submission.");
                    return;
                }
            }
        }
        throw new IllegalStateException("Timed out after " + seen.size() + " observations for attempt " + request.attemptId());
    }
}

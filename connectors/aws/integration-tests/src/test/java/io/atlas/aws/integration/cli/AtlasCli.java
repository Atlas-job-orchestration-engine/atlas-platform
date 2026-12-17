package io.atlas.aws.integration.cli;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.atlas.platform.contracts.ContractJson;
import io.atlas.platform.contracts.ExecutionCommand;
import io.atlas.platform.contracts.ExecutionObservation;
import io.atlas.platform.contracts.ExecutionObservation.Evidence;
import io.atlas.platform.contracts.RouteCatalog;
import io.atlas.platform.contracts.WorkerRoute;
import io.atlas.platform.routing.PinnedAttempt;
import io.atlas.platform.testkit.SimulatedProvider;

import java.io.BufferedReader;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.PrintStream;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

public final class AtlasCli {
    static final ObjectMapper JSON = ContractJson.mapper();
    static final String INGRESS = "atlas.test.aws.request.v1";
    static final List<String> WORKERS = List.of("batch", "ec2-ssm", "lambda-sync", "lambda-async", "glue", "ecs");
    static final List<String> SCENARIOS = List.of("succeed", "fail", "reject", "uncertain");
    static final String NAME = "[A-Za-z0-9_.-]{1,128}";
    private final BufferedReader input;
    final PrintStream out;

    AtlasCli(BufferedReader input, PrintStream out) {
        this.input = input;
        this.out = out;
    }

    public static void main(String[] args) {
        try {
            new AtlasCli(new BufferedReader(new InputStreamReader(System.in)), System.out).run(args);
        } catch (Exception e) {
            System.err.println("Test stopped. " + e.getMessage());
            if (args.length > 0 && args[0].startsWith("--broker")) {
                System.err.println("Check the broker connection and the printed attempt before sending another command.");
            } else if (e instanceof java.sql.SQLException || e instanceof org.apache.kafka.common.KafkaException
                    || e instanceof java.util.concurrent.ExecutionException || e instanceof java.util.concurrent.TimeoutException) {
                System.err.println("Check Docker and the local stack (atlas --up <worker>). Check the original job run before retrying.");
            }
            System.exit(1);
        }
    }

    void run(String... args) throws Exception {
        out.println("Atlas AWS connector tests | Never enter keys, passwords or external ID values.");
        if (args.length == 2 && args[0].equals("--load")) {
            load(Integer.parseInt(args[1]));
            return;
        }
        if (args.length == 4 && args[0].equals("--probe")) {
            WorkerProbe.run(route(args[1]), Integer.parseInt(args[2]), Integer.parseInt(args[3]), out);
            return;
        }
        boolean hasMode = args.length > 0 && args[0].startsWith("--");
        String mode = hasMode ? args[0] : "--offline";
        int first = hasMode ? 1 : 0;
        boolean broker = List.of("--broker", "--broker-native", "--broker-demo").contains(mode);
        if (!(broker || List.of("--offline", "--live", "--register", "--aws", "--aws-kafka", "--aws-check", "--aws-profiles").contains(mode))
                || args.length > first + 1 || args.length > first && args[first].startsWith("--")) {
            throw new IllegalArgumentException("Run atlas --help for supported modes and registration files.");
        }
        boolean aws = mode.startsWith("--aws");
        boolean nativeBroker = mode.equals("--broker-native");
        if (broker) out.println(nativeBroker ? "KAFKA | Publishes one request for a native worker. It may start a real job."
                : "KAFKA | Publishes one simulator request and prints matching observations.");
        else if (aws) out.println(mode.equals("--aws-check") || mode.equals("--aws-profiles") ? "AWS | STS checks only. No job submission."
                : "REAL AWS | Submits one job. AWS charges and workload side effects apply.");
        else out.println("No AWS calls. Use ./atlas --aws with a trusted registration for a real job.");
        String file = args.length == first ? null : args[first];
        if (file == null) {
            boolean useTemplate = aws || nativeBroker;
            out.println((useTemplate ? "Templates: " : "Example: ") + System.getProperty("atlas.cli.home", "connectors/aws/integration-tests/src/test/cli")
                    + (useTemplate ? "/templates/ (use your filled file)" : "/examples/batch.json"));
            out.print("Registration JSON file > ");
            out.flush();
            file = input.readLine();
            if (file == null) throw new EOFException("No registration file supplied");
            file = file.trim();
            if (file.length() >= 2 && (file.startsWith("\"") && file.endsWith("\"")
                    || file.startsWith("'") && file.endsWith("'"))) file = file.substring(1, file.length() - 1);
        }
        if (file.isBlank()) throw new IllegalArgumentException("A registration file is required");
        if (file.startsWith("~/")) file = System.getProperty("user.home") + file.substring(1);
        var path = Path.of(System.getProperty("atlas.cli.cwd", ".")).resolve(file).normalize();
        var registration = Registration.read(path);
        var route = registration.route();
        if (broker) {
            BrokerTrace.run(registration, nativeBroker, mode.equals("--broker-demo"), out);
            return;
        }
        if (mode.equals("--aws-profiles")) {
            AwsRun.findProfiles(registration, out);
            return;
        }
        if (aws) {
            AwsRun.start(registration, mode, out);
            return;
        }
        out.printf("Validated %s | %s | %s | scenario %s%n", registration.job().node(), route.jobType(),
                route.workerId(), registration.scenario());
        switch (mode) {
            case "--register" -> registration.preview(out);
            case "--live" -> {
                out.println("LIVE LOCAL | Kafka and PostgreSQL | simulated provider");
                LiveTrace.run(registration, out);
            }
            default -> offline(registration);
        }
    }

    static WorkerRoute route(String worker) {
        return RouteCatalog.aws("aws-" + worker).route();
    }

    record Job(String node, int version, String priority, int deadlineSeconds) {
        ExecutionCommand simulator(WorkerRoute route, String scenario) {
            if (!SCENARIOS.contains(scenario)) throw new IllegalArgumentException("Unknown simulator scenario");
            return command(route, "local", "mock-atlas", "simulator", 1, JSON.createObjectNode().put("scenario", scenario),
                    UUID.randomUUID().toString(), null);
        }

        ExecutionCommand command(WorkerRoute route, String tenant, String app, String ref, int targetVersion,
                                 JsonNode params, String job, String cause) {
            var now = Instant.now();
            var request = new ExecutionCommand(1, UUID.randomUUID().toString(), ExecutionCommand.REQUEST, now,
                    tenant, app, UUID.randomUUID().toString(), node, job, UUID.randomUUID().toString(), 1, "AWS",
                    route.jobType(), ref, targetVersion, version, tenant + ":" + job + ":1", job, cause, priority,
                    params, now.plusSeconds(deadlineSeconds), new ExecutionCommand.Route(route.workerId(), route.routeVersion()),
                    null, null);
            request.validate(route, request.key());
            return request;
        }
    }

    static List<String> expected(ExecutionCommand request) {
        return switch (request.parameters().path("scenario").asText()) {
            case "reject" -> List.of("SUBMITTING", "FAILED");
            case "uncertain" -> List.of("SUBMITTING", "UNKNOWN");
            case "succeed" -> List.of("SUBMITTING", "SUBMITTED", "RUNNING", "SUCCEEDED");
            case "fail" -> List.of("SUBMITTING", "SUBMITTED", "RUNNING", "FAILED");
            default -> throw new IllegalArgumentException("Unexpected simulator parameters");
        };
    }

    private void offline(Registration registration) throws IOException {
        out.println("OFFLINE | illustrative events only. No broker, database or worker process.");
        var trigger = registration.trigger();
        out.printf("1  Test ingress %s | key %s%n%s%n", INGRESS, trigger.key(), pretty(trigger));
        out.println("2  Registration lookup from the file (offline)");
        var request = registration.resolve(trigger, out);
        var route = registration.route();
        var pin = new PinnedAttempt(request, route);
        out.printf("3  Test router -> %s | key %s%n%s%n", pin.commandDestination(request), request.key(), pretty(request));
        out.printf("4  Expected listener %s / CommandListener | group local-%s | SimulatedProvider%n",
                route.workerId(), RouteCatalog.aws(route.workerId()).consumerGroup());
        for (var event : simulate(request)) {
            out.printf("5  Modelled %s | %s | #%d %s%n%s%n", route.observationTopic(), request.key(),
                    event.observationSequence(), event.executionStatus(), pretty(event));
        }
        if (request.parameters().path("scenario").asText().equals("uncertain")) {
            out.println("UNKNOWN requires reconciliation before any retry.");
        }
        out.println("Technical evidence alone does not advance the DAG.");
    }

    static List<ExecutionObservation> simulate(ExecutionCommand request) {
        var provider = new SimulatedProvider();
        var events = new ArrayList<ExecutionObservation>();
        events.add(ExecutionObservation.from(request, Instant.now(), 1, "COMMAND_ACCEPTED", "SUBMITTING",
                null, null, new Evidence("WORKER_LEDGER", "COMMAND_PERSISTED")));
        var submitted = provider.submit(request);
        String id = submitted.nativeId();
        var evidence = new Evidence("SIMULATOR", submitted.evidenceRef());
        switch (submitted.disposition()) {
            case REJECTED -> events.add(ExecutionObservation.from(request, Instant.now(), 2,
                    "SUBMISSION_REJECTED", "FAILED", null, null, evidence));
            case UNCERTAIN -> events.add(ExecutionObservation.from(request, Instant.now(), 2,
                    "UNCERTAIN", "UNKNOWN", null, null, evidence));
            case ACKNOWLEDGED -> {
                events.add(ExecutionObservation.from(request, Instant.now(), 2, "SUBMISSION_ACKNOWLEDGED",
                        "SUBMITTED", id, submitted.nativeStatus(), evidence));
                for (int sequence = 3; sequence <= 4; sequence++) {
                    var result = provider.observe(request, id, events.getLast().executionStatus(), false);
                    events.add(ExecutionObservation.from(request, Instant.now(), sequence,
                            sequence == 3 ? "NATIVE_PROGRESS" : "NATIVE_TERMINAL", result.status().name(),
                            id, result.nativeStatus(), new Evidence("SIMULATOR", result.evidenceRef())));
                }
            }
        }
        return events;
    }

    private void load(int count) throws IOException {
        if (count < 1 || count > 1_000_000) throw new IllegalArgumentException("Choose 1 to 1000000 attempts");
        var job = new Job("offline-load", 1, "STANDARD", 300);
        long start = System.nanoTime(), observations = 0, bytes = 0;
        for (int i = 0; i < count; i++) {
            var route = route(WORKERS.get(i % WORKERS.size()));
            var command = JSON.writeValueAsBytes(job.simulator(route, "succeed"));
            var request = JSON.readValue(command, ExecutionCommand.class);
            bytes += command.length;
            var pin = new PinnedAttempt(request, route);
            pin.commandDestination(request);
            var statuses = expected(request);
            var events = simulate(request);
            if (events.size() != statuses.size()) throw new IllegalStateException("Missing evidence");
            int sequence = 0;
            for (var observation : events) {
                var payload = JSON.writeValueAsBytes(observation);
                var decoded = JSON.readValue(payload, ExecutionObservation.class);
                if (!pin.matchesObservation(route.observationTopic(), request.key(), decoded)
                        || !statuses.get(sequence).equals(decoded.executionStatus()) || ++sequence != decoded.observationSequence()) {
                    throw new IllegalStateException("Evidence mismatch at attempt " + i);
                }
                observations++;
                bytes += payload.length;
            }
        }
        double seconds = (System.nanoTime() - start) / 1e9;
        out.printf("OFFLINE sequential JSON + routing + SimulatedProvider only | %d jobs | %d observations | %d bytes | %.2f s | %.0f jobs/s%n",
                count, observations, bytes, seconds, count / seconds);
        out.println("Excludes Kafka, PostgreSQL, workers, concurrency and AWS. This is not system throughput.");
    }

    static String pretty(Object data) throws IOException {
        return JSON.writerWithDefaultPrettyPrinter().writeValueAsString(data);
    }
}

package io.atlas.aws.integration.cli;

import io.atlas.aws.lambda.LambdaAdapter;
import io.atlas.aws.lambda.LambdaInvokeClient;
import io.atlas.aws.lambda.LambdaNativeInfrastructure;
import io.atlas.platform.contracts.ExecutionCommand;
import io.atlas.platform.contracts.ExecutionObservation;
import io.atlas.platform.contracts.NativeAdapter;
import io.atlas.platform.contracts.NativeAdapter.Attempt;
import io.atlas.platform.contracts.NativeAdapter.OutcomeKind;
import io.atlas.platform.contracts.NativeExecutionAdapter.Disposition;
import io.atlas.platform.contracts.NativeObservationAdapter.Status;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;

import static io.atlas.aws.integration.cli.AtlasCli.*;

/** Runs the selected worker's native adapter once without starting background queue consumers. */
final class NativeJob {
    @FunctionalInterface
    interface Sink {
        void accept(ExecutionObservation event) throws Exception;
    }

    public static void main(String[] args) {
        try (var context = new AnnotationConfigApplicationContext()) {
            if (args.length != 1 || !("--aws".equals(args[0]) || "--aws-kafka".equals(args[0]))) {
                throw new IllegalArgumentException("Explicit AWS mode required");
            }
            var registration = Registration.parse(System.in.readNBytes(1_048_577));
            var adapter = adapter(context, registration.route().workerId());
            adapter.validateTarget(registration.target());
            if ("--aws-kafka".equals(args[0])) {
                LiveTrace.runNative(registration, adapter, System.out);
            } else {
                System.out.println("Direct native adapter | file lookup | no Kafka or database");
                var request = registration.nativeRequest(registration.trigger(), System.out);
                System.out.println(pretty(request));
                execute(registration, request, adapter, System.out, event -> System.out.println(pretty(event)),
                        Duration.ofMinutes(15), Duration.ofSeconds(5));
            }
        } catch (Exception e) {
            System.err.println("Native execution stopped. " + (e instanceof IllegalArgumentException
                    || e instanceof IllegalStateException ? e.getMessage() : e.getClass().getSimpleName()));
            System.exit(1);
        }
    }

    static NativeAdapter<?> adapter(AnnotationConfigApplicationContext context, String id) throws Exception {
        Class<?> config = switch (id) {
            case "aws-ecs" -> Class.forName("io.atlas.aws.ecs.EcsConfiguration");
            case "aws-batch" -> Class.forName("io.atlas.aws.batch.BatchNativeConfiguration");
            case "aws-ec2-ssm" -> Class.forName("io.atlas.aws.ec2ssm.SsmNativeConfiguration");
            case "aws-lambda-sync", "aws-lambda-async" -> LambdaNativeInfrastructure.class;
            default -> throw new IllegalArgumentException("No native AWS implementation for that job type");
        };
        context.getEnvironment().setActiveProfiles("native");
        context.register(config);
        // The real worker also wires queue pollers. A single CLI attempt must never drain a shared queue.
        context.addBeanFactoryPostProcessor(factory -> {
            for (String name : factory.getBeanDefinitionNames()) factory.getBeanDefinition(name).setLazyInit(true);
        });
        context.refresh();
        if (config == LambdaNativeInfrastructure.class) {
            return new LambdaAdapter(id.endsWith("-sync") ? LambdaAdapter.Mode.SYNC : LambdaAdapter.Mode.ASYNC,
                    context.getBean(LambdaInvokeClient.class));
        }
        return context.getBean(NativeAdapter.class);
    }

    static <P> void execute(Registration registration, ExecutionCommand request, NativeAdapter<P> adapter,
                            PrintStream out, Sink sink, Duration timeout, Duration interval) throws Exception {
        var target = registration.target();
        request.validate(registration.route(), request.key());
        if (!request.requestsExecution() || !target.authorizes(request) || !registration.job().node().equals(request.nodeId())
                || request.jobDefinitionVersion() != registration.job().version()
                || !registration.document().get("parameters").equals(request.parameters())) {
            throw new IllegalArgumentException("Native command differs from registration");
        }
        adapter.validateTarget(target);
        var parameters = adapter.parameters(target, request.parameters());
        String token = UUID.nameUUIDFromBytes(JSON.writeValueAsString(request.attemptBinding())
                .getBytes(StandardCharsets.UTF_8)).toString();
        out.printf("Native %s | jobRunId=%s attemptId=%s token=%s%n",
                adapter.getClass().getSimpleName(), request.jobRunId(), request.attemptId(), token);
        var now = Instant.now();
        if (!now.isBefore(request.submissionDeadlineAt())) throw new IllegalStateException("Submission deadline expired before dispatch");
        var receipt = adapter.submit(new Attempt<>(request, target, parameters, token, now, null, "PENDING"));
        if (receipt.disposition() != Disposition.ACKNOWLEDGED) {
            boolean rejected = receipt.disposition() == Disposition.REJECTED;
            sink.accept(ExecutionObservation.from(request, Instant.now(), 1, rejected ? "SUBMISSION_REJECTED" : "UNCERTAIN",
                    rejected ? "FAILED" : "UNKNOWN", null, receipt.nativeStatus(), receipt.evidence()));
            throw new IllegalStateException(receipt.disposition() + " " + receipt.nativeStatus()
                    + (rejected ? ". Check the registration and --aws-check." : ". Reconcile the original token. Do not resubmit."));
        }
        var identity = receipt.identity();
        if (!target.contains(identity)) throw new IllegalStateException("Unbound submission. Reconcile before retry.");
        out.println("AWS accepted | " + identity.executionId());
        long sequence = 1;
        sink.accept(ExecutionObservation.from(request, Instant.now(), sequence, "SUBMISSION_ACKNOWLEDGED", "SUBMITTED",
                identity.executionId(), receipt.nativeStatus(), receipt.evidence(), identity));
        if ("aws-lambda-async".equals(target.workerId())) {
            out.println("SUBMITTED only. Verify completion via the registered Lambda destination. This CLI does not consume SQS.");
            return;
        }
        var result = receipt.terminal();
        String state = "SUBMITTED";
        long end = System.nanoTime() + timeout.toNanos();
        while (result != null || System.nanoTime() < end) {
            if (result == null) {
                Thread.sleep(interval);
                var attempt = new Attempt<>(request, target, parameters, token, now, identity, state);
                result = adapter.eventDriven() ? adapter.reconcile(attempt) : adapter.observe(attempt);
            }
            if (result.kind() == OutcomeKind.UNSUPPORTED) break;
            if (result.kind() == OutcomeKind.EVIDENCE) {
                if (!identity.equals(result.identity())) throw new IllegalStateException("AWS observation identity changed");
                if (!state.equals(result.status().name())) {
                    state = result.status().name();
                    sink.accept(ExecutionObservation.from(request, Instant.now(), ++sequence,
                            result.isTerminal() ? "NATIVE_TERMINAL" : "NATIVE_PROGRESS", state, identity.executionId(),
                            result.nativeStatus(), result.evidence(), identity));
                }
                if (result.isTerminal()) {
                    if (result.status() != Status.SUCCEEDED) throw new IllegalStateException("AWS job ended " + state);
                    out.println("SUCCEEDED | confirmed by " + result.evidence().source());
                    return;
                }
            } else if (result.kind() == OutcomeKind.UNAVAILABLE) {
                out.println("AWS status unavailable. Checking the same execution again.");
            }
            result = null;
        }
        sink.accept(ExecutionObservation.from(request, Instant.now(), ++sequence, "UNCERTAIN", "UNKNOWN",
                identity.executionId(), null, new ExecutionObservation.Evidence("CLI", "NO_TERMINAL_EVIDENCE"), identity));
        throw new IllegalStateException("No terminal proof. The job may still be running. No cancellation or resubmission.");
    }
}

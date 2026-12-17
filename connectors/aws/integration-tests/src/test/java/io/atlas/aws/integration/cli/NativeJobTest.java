package io.atlas.aws.integration.cli;

import com.fasterxml.jackson.databind.JsonNode;
import io.atlas.platform.contracts.AuthorizedTarget;
import io.atlas.platform.contracts.ExecutionCommand;
import io.atlas.platform.contracts.ExecutionObservation;
import io.atlas.platform.contracts.ExecutionObservation.Evidence;
import io.atlas.platform.contracts.NativeAdapter;
import io.atlas.platform.contracts.NativeExecutionAdapter.Disposition;
import io.atlas.platform.contracts.NativeObservationAdapter.Status;
import io.atlas.platform.contracts.ScopedNativeIdentity;
import java.io.OutputStream;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.AwsSessionCredentials;
import software.amazon.awssdk.services.sts.StsClient;
import software.amazon.awssdk.services.sts.model.GetSessionTokenRequest;
import software.amazon.awssdk.services.sts.model.GetSessionTokenResponse;
import java.io.PrintStream;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;

import static org.junit.jupiter.api.Assertions.*;

class NativeJobTest {
    private final PrintStream out = new PrintStream(OutputStream.nullOutputStream());
    private final List<ExecutionObservation> events = new ArrayList<>();

    private Registration registration(String id) throws Exception {
        return Registration.read(Path.of("src/test/cli/examples/" + id + ".json"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"ecs", "batch", "ec2-ssm", "lambda-sync", "lambda-async"})
    void realCommandUsesOriginalBindingAndKeepsAuthorityOffKafka(String id) throws Exception {
        var registration = registration(id);
        var trigger = registration.trigger();
        var command = registration.nativeRequest(trigger, out);
        assertTrue(registration.target().authorizes(command));
        assertEquals(trigger.key(), command.key());
        assertEquals(trigger.eventId(), command.causationId());
        assertEquals(registration.document().get("parameters"), command.parameters());
        String wire = AtlasCli.JSON.writeValueAsString(command);
        assertFalse(wire.contains("scenario") || wire.contains("arn:") || wire.contains("credentialRef"));
        assertEquals(command, AtlasCli.JSON.readValue(wire, ExecutionCommand.class));
        assertNotEquals(registration.route().commandTopic(), LiveTrace.isolated(registration.route().commandTopic()));
        assertThrows(IllegalArgumentException.class, () -> registration.nativeRequest(registration("glue").trigger(), out));
    }

    @Test
    void nativeRegistrationDoesNotRequireSimulatorSettings() throws Exception {
        var file = registration("ecs").document();
        file.remove("simulationScenario");
        var nativeOnly = Registration.parse(AtlasCli.JSON.writeValueAsBytes(file));
        assertTrue(nativeOnly.nativeRequest(nativeOnly.trigger(), out).parameters().isEmpty());
        assertEquals("atlas.test.native.execution.command.aws.ecs.v1",
                LiveTrace.isolated(nativeOnly.route().commandTopic()));
    }

    @Test
    void sourceSessionRequiresCorrectAccountAndExactRole() {
        String role = "arn:aws:iam::111122223333:role/path/test";
        String caller = "arn:aws:sts::111122223333:assumed-role/test/session";
        assertTrue(AwsRun.matchesSource(role, caller));
        assertFalse(AwsRun.matchesSource(role, caller.replace("test/", "test2/")));
        assertFalse(AwsRun.matchesSource(role, caller.replace("1111", "2222")));
    }

    @Test
    void profileDiscoveryOnlySuggestsVerifiedMatches() {
        var bytes = new java.io.ByteArrayOutputStream();
        var log = new PrintStream(bytes);
        var source = "arn:aws:iam::111122223333:role/worker";
        AwsRun.findProfiles(source, log, List.of("expired", "elsewhere", "demo", "malformed;skip"), name -> {
            if (name.equals("expired")) throw software.amazon.awssdk.core.exception.SdkClientException.create("sensitive");
            assertNotEquals("malformed;skip", name);
            String account = name.equals("demo") ? "111122223333" : "444455556666";
            return software.amazon.awssdk.services.sts.model.GetCallerIdentityResponse.builder()
                    .account(account).arn("arn:aws:sts::" + account + ":assumed-role/worker/session").build();
        });
        var text = bytes.toString(java.nio.charset.StandardCharsets.UTF_8);
        assertEquals(List.of("export AWS_PROFILE=demo"), text.lines().filter(l -> l.startsWith("export ")).toList());
        assertTrue(text.contains("already using source role"));
        assertTrue(text.contains("expired | could not verify identity"));
        assertFalse(text.contains("sensitive"));
        assertThrows(IllegalStateException.class, () -> AwsRun.findProfiles(source, log, List.of(), name -> fail()));
    }

    @Test
    void localIamUserKeepsTeamTargetAndNeverEntersKafka() throws Exception {
        var original = registration("ecs");
        var doc = original.document().deepCopy();
        var aws = (com.fasterxml.jackson.databind.node.ObjectNode) doc.get("aws");
        String user = "arn:aws:iam::444455556666:user/developers/mac";
        aws.put("sourceUserArn", user);
        assertThrows(IllegalArgumentException.class, () -> Registration.parse(AtlasCli.JSON.writeValueAsBytes(doc)));
        aws.remove("sourceRoleArn");
        var local = Registration.parse(AtlasCli.JSON.writeValueAsBytes(doc));
        assertEquals(user, local.sourceArn());
        assertEquals(original.target(), local.target());
        var request = local.nativeRequest(local.trigger(), out);
        assertTrue(local.target().authorizes(request));
        assertFalse(AtlasCli.JSON.writeValueAsString(request).contains(user));
        var bytes = new java.io.ByteArrayOutputStream();
        local.preview(new PrintStream(bytes));
        var preview = bytes.toString(java.nio.charset.StandardCharsets.UTF_8);
        assertTrue(preview.contains(user));
        assertFalse(preview.contains(original.sourceArn()));
        for (var invalid : List.of("*", "arn:aws:iam::444455556666:root", original.sourceArn())) {
            aws.put("sourceUserArn", invalid);
            assertThrows(IllegalArgumentException.class, () -> Registration.parse(AtlasCli.JSON.writeValueAsBytes(doc)));
        }
        aws.remove("sourceUserArn");
        assertThrows(IllegalArgumentException.class, () -> Registration.parse(AtlasCli.JSON.writeValueAsBytes(doc)));
    }

    @Test
    void localSessionFailsClosedAndExchangesOnlyLongLivedCredentials() {
        var client = new StsClient() {
            int calls;
            public String serviceName() { return "sts"; }
            public void close() {}
            public GetSessionTokenResponse getSessionToken(GetSessionTokenRequest request) {
                calls++;
                assertEquals(1800, request.durationSeconds());
                return GetSessionTokenResponse.builder().credentials(c -> c.accessKeyId("temporary")
                        .secretAccessKey("fixture").sessionToken("fixture-token")).build();
            }
        };
        var user = "arn:aws:iam::444455556666:user/mac";
        var initial = AwsBasicCredentials.create("initial", "fixture");
        assertThrows(IllegalArgumentException.class, () -> AwsRun.localSession(user, user + "2", initial, client));
        assertEquals(0, client.calls);
        AwsSessionCredentials temporary = AwsRun.localSession(user, user, initial, client);
        assertEquals("temporary", temporary.accessKeyId());
        assertSame(temporary, AwsRun.localSession(user, user, temporary, client));
        assertEquals(1, client.calls);
    }

    @Test
    void localProfileMustMatchExactUserEvenWhenAccountsMatch() {
        var bytes = new java.io.ByteArrayOutputStream();
        String user = "arn:aws:iam::444455556666:user/mac";
        AwsRun.findProfiles(user, new PrintStream(bytes), List.of("other", "mac"), name ->
                software.amazon.awssdk.services.sts.model.GetCallerIdentityResponse.builder()
                        .account("444455556666").arn("arn:aws:iam::444455556666:user/" + name).build());
        assertEquals(List.of("export AWS_PROFILE=mac"), bytes.toString(java.nio.charset.StandardCharsets.UTF_8)
                .lines().filter(l -> l.startsWith("export ")).toList());
    }

    @Test
    void crossAccountDenialPointsToRoleOwnerWithoutExposingSecrets() {
        var bytes = new java.io.ByteArrayOutputStream();
        var log = new PrintStream(bytes);
        String caller = "arn:aws:iam::111122223333:user/demo";
        String source = "arn:aws:iam::444455556666:role/path/worker";
        String target = "arn:aws:iam::777788889999:role/target";
        AwsRun.showChain(log, caller, source, target);
        AwsRun.explainDenial(log, caller, source, true);
        String text = bytes.toString(java.nio.charset.StandardCharsets.UTF_8);
        assertTrue(text.contains("Cross-account first step (111122223333 -> 444455556666)"));
        assertTrue(text.contains("GetRole with this profile searches 111122223333"));
        assertTrue(text.contains("authorized AWS_PROFILE in 444455556666") && text.contains("--role-name worker"));
        assertTrue(text.contains("Target role and workload permissions have not been tested"));
        assertFalse(text.contains("authorized AWS_PROFILE in 777788889999") || text.contains("ExternalId"));
    }

    @Test
    void sameAccountFirstStepAndSeparateTargetDenial() {
        var bytes = new java.io.ByteArrayOutputStream();
        var log = new PrintStream(bytes);
        String source = "arn:aws:iam::111122223333:role/source";
        String target = "arn:aws:iam::444455556666:role/target";
        AwsRun.showChain(log, "arn:aws:sts::111122223333:assumed-role/source/session", source, target);
        AwsRun.explainDenial(log, source, target, false);
        String text = bytes.toString(java.nio.charset.StandardCharsets.UTF_8);
        assertFalse(text.contains("Cross-account first step") || text.contains("ECS-only"));
        assertTrue(text.contains("authorized AWS_PROFILE in 444455556666") && text.contains("--role-name target"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"lambda-sync", "lambda-async"})
    void constructsRealLambdaAdapterWithoutBackgroundConsumersOrAwsCalls(String id) throws Exception {
        try (var context = new AnnotationConfigApplicationContext()) {
            var registration = registration(id);
            var adapter = NativeJob.adapter(context, "aws-" + id);
            adapter.validateTarget(registration.target());
            adapter.parameters(registration.target(), registration.document().get("parameters"));
            assertFalse(context.getBeanFactory().containsSingleton("sqsEventPoller"));
        }
    }

    static class Fixture implements NativeAdapter<String> {
        int calls, reads;
        Disposition disposition = Disposition.ACKNOWLEDGED;
        Status end = Status.SUCCEEDED;
        boolean mismatch;
        final Evidence evidence = new Evidence("TEST", "FIXTURE");

        public void validateTarget(AuthorizedTarget target) {}
        public String parameters(AuthorizedTarget t, JsonNode parameters) { return "validated"; }

        public Receipt submit(Attempt<String> attempt) {
            calls++;
            assertEquals("validated", attempt.parameters());
            assertEquals("PENDING", attempt.state());
            assertNull(attempt.identity());
            if (disposition != Disposition.ACKNOWLEDGED) return new Receipt(disposition, null, "ERROR", evidence, null);
            var t = attempt.target();
            return new Receipt(disposition, new ScopedNativeIdentity(t.accountId(), t.region(),
                    t.resourceArn(), "first"), "SUBMITTED", evidence, null);
        }

        public Outcome observe(Attempt<String> attempt) {
            var id = attempt.identity();
            if (mismatch) id = new ScopedNativeIdentity(id.accountId(), id.region(), id.resourceScope(), "different");
            reads++;
            if (reads == 1) return Outcome.unavailable();
            var status = reads <= 3 ? Status.RUNNING : end;
            return new Outcome(OutcomeKind.EVIDENCE, status, id, status.name(), evidence);
        }
    }

    private void execute(Fixture adapter, Duration limit) throws Exception {
        var r = registration("ecs");
        NativeJob.execute(r, r.nativeRequest(r.trigger(), out), adapter, out, events::add, limit, Duration.ZERO);
    }

    private List<String> statuses() {
        return events.stream().map(ExecutionObservation::executionStatus).toList();
    }

    @Test
    void submissionIsOnceAndRepeatedProgressIsSuppressed() throws Exception {
        var adapter = new Fixture();
        execute(adapter, Duration.ofSeconds(1));
        assertEquals(1, adapter.calls);
        assertEquals(4, adapter.reads);
        assertEquals(List.of("SUBMITTED", "RUNNING", "SUCCEEDED"), statuses());
        for (int i = 0; i < events.size(); i++) {
            assertEquals(i + 1, events.get(i).observationSequence());
            assertEquals("first", events.get(i).nativeIdentity().executionId());
        }
    }

    @Test
    void providerFailureOverridesSucceedScenario() {
        var adapter = new Fixture();
        adapter.end = Status.FAILED;
        assertThrows(IllegalStateException.class, () -> execute(adapter, Duration.ofSeconds(1)));
        assertEquals(List.of("SUBMITTED", "RUNNING", "FAILED"), statuses());
        assertEquals(1, adapter.calls);
    }

    @Test
    void alteredIdentityCannotConcludeRun() {
        var adapter = new Fixture();
        adapter.mismatch = true;
        assertThrows(IllegalStateException.class, () -> execute(adapter, Duration.ofSeconds(1)));
        assertEquals(List.of("SUBMITTED"), statuses());
    }

    @Test
    void timeoutIsUnknownWithoutRetry() {
        var adapter = new Fixture();
        assertThrows(IllegalStateException.class, () -> execute(adapter, Duration.ZERO));
        assertEquals(List.of("SUBMITTED", "UNKNOWN"), statuses());
        assertEquals(1, adapter.calls);
    }

    @ParameterizedTest
    @ValueSource(strings = {"REJECTED", "UNCERTAIN"})
    void negativeReceiptNeverBecomesSuccess(String disposition) {
        var adapter = new Fixture();
        adapter.disposition = Disposition.valueOf(disposition);
        assertThrows(IllegalStateException.class, () -> execute(adapter, Duration.ofSeconds(1)));
        assertEquals(List.of(disposition.equals("REJECTED") ? "FAILED" : "UNKNOWN"), statuses());
        assertEquals(1, adapter.calls);
        assertEquals(0, adapter.reads);
    }

    @Test
    void simulatorCommandCannotReachAws() throws Exception {
        var r = registration("ecs");
        var adapter = new Fixture();
        var command = r.resolve(r.trigger(), out);
        assertThrows(IllegalArgumentException.class, () -> NativeJob.execute(r, command, adapter, out,
                events::add, Duration.ZERO, Duration.ZERO));
        assertEquals(0, adapter.calls);
    }

    @Test
    @EnabledIfSystemProperty(named = "atlas.smoke", matches = "true")
    void kafkaNativePathUsesOnlyThisAttemptAndAnInjectedFixture() throws Exception {
        var adapter = new Fixture() {
            @Override public Outcome observe(Attempt<String> attempt) {
                return new Outcome(OutcomeKind.EVIDENCE, Status.SUCCEEDED, attempt.identity(), "STOPPED", evidence);
            }
        };
        var bytes = new java.io.ByteArrayOutputStream();
        var r = registration("ecs");
        LiveTrace.runNative(r, adapter, new PrintStream(bytes));
        String trace = bytes.toString(java.nio.charset.StandardCharsets.UTF_8);
        assertEquals(1, adapter.calls);
        assertTrue(trace.contains("RECEIVED " + LiveTrace.isolated(r.route().commandTopic())));
        assertTrue(trace.contains("RECEIVED " + LiveTrace.isolated(r.route().observationTopic()) + " #2 SUCCEEDED"));
        assertFalse(trace.contains("SIMULATOR") || trace.contains("roleArn"));
    }
}

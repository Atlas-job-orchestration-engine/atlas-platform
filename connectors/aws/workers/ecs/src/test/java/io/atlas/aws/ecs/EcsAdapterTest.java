package io.atlas.aws.ecs;

import com.fasterxml.jackson.databind.node.ObjectNode;
import io.atlas.platform.contracts.*;
import io.atlas.platform.contracts.NativeAdapter.Attempt;
import io.atlas.platform.contracts.NativeAdapter.OutcomeKind;
import io.atlas.platform.contracts.NativeExecutionAdapter.Disposition;
import io.atlas.platform.contracts.NativeObservationAdapter.Status;
import java.io.File;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.services.ecs.EcsClient;
import software.amazon.awssdk.services.ecs.model.*;

import static org.junit.jupiter.api.Assertions.*;

class EcsAdapterTest {
    private final Fake client = new Fake();
    private final EcsAdapter adapter = new EcsAdapter(target -> client);
    private final com.fasterxml.jackson.databind.ObjectMapper json = ContractJson.mapper();
    private ObjectNode registry;
    private ObjectNode event;
    private AuthorizedTarget target;
    private ExecutionCommand command;
    private EcsTarget config;
    private ScopedNativeIdentity identity;
    private Task task;

    @BeforeEach
    void setup() throws Exception {
        registry = (ObjectNode) json.readTree(new File("fixtures/registry.v1.json")).at("/targets/0");
        target = json.treeToValue(registry, AuthorizedTarget.class);
        command = json.readValue(new File("fixtures/request.v1.json"), ExecutionCommand.class);
        command.validate(WorkerRoute.aws("ecs", "ECS_RUN_TASK"), command.key());
        config = adapter.parameters(target, command.parameters());
        event = (ObjectNode) json.readTree(new File("fixtures/stopped.v1.json"));
        identity = adapter.decode(target, event).outcome().identity();
        task = Task.builder().taskArn(identity.executionId()).clusterArn(config.cluster())
                .taskDefinitionArn(config.definition()).startedBy(event.at("/detail/startedBy").asText())
                .group("job-1:attempt-1").lastStatus("RUNNING").build();
        client.task = task;
        client.response = RunTaskResponse.builder().tasks(task).build();
    }

    private Attempt<EcsTarget> attempt(ScopedNativeIdentity id, String state) {
        return new Attempt<>(command, target, config, task.startedBy(), Instant.now(), id, state);
    }

    private NativeAdapter.Receipt submit() {
        return adapter.submit(attempt(null, "PENDING"));
    }

    private NativeAdapter.Outcome observe() {
        return adapter.observe(attempt(identity, "SUBMITTED"));
    }

    @Test
    void deterministicReplayAcknowledgesOnly() {
        var receipt = submit();
        assertEquals(Disposition.ACKNOWLEDGED, receipt.disposition());
        assertEquals(identity, receipt.identity());
        assertNull(receipt.terminal());
        assertEquals(receipt, submit());
        var request = client.calls.getFirst();
        assertEquals(request, client.calls.getLast());
        assertEquals(64, request.clientToken().length());
        assertEquals(config.definition(), request.taskDefinition());
        assertEquals(config.cluster(), request.cluster());
        assertEquals(task.startedBy(), request.startedBy());
        assertEquals(Disposition.UNCERTAIN, adapter.submit(attempt(null, "UNKNOWN")).disposition());
        assertEquals(2, client.calls.size());
    }

    @Test
    void failuresAndAmbiguousResponses() {
        var failure = Failure.builder().reason("sensitive").build();
        client.response = RunTaskResponse.builder().failures(failure).build();
        var rejected = submit();
        assertEquals(Disposition.REJECTED, rejected.disposition());
        assertFalse(rejected.toString().contains("sensitive"));
        client.response = client.response.toBuilder().tasks(task).build();
        assertEquals(Disposition.UNCERTAIN, submit().disposition());
        client.response = RunTaskResponse.builder().tasks(Task.builder().build()).build();
        assertEquals(Disposition.UNCERTAIN, submit().disposition());
        client.response = RunTaskResponse.builder().build();
        assertEquals(Disposition.UNCERTAIN, submit().disposition());
    }

    @Test
    void serviceErrors() {
        client.error = EcsException.builder().statusCode(403).build();
        assertEquals("ACCESS_DENIED", submit().nativeStatus());
        client.error = EcsException.builder().statusCode(429).build();
        assertEquals("THROTTLED", submit().nativeStatus());
        client.error = EcsException.builder().statusCode(500).build();
        assertEquals(Disposition.UNCERTAIN, submit().disposition());
        client.error = InvalidParameterException.builder().build();
        assertEquals(Disposition.REJECTED, submit().disposition());
    }

    @Test
    void lostResponseReconcilesByTokenWithoutResubmitting() {
        client.error = SdkClientException.create("timeout");
        assertEquals(Disposition.UNCERTAIN, submit().disposition());
        assertEquals(OutcomeKind.UNAVAILABLE, observe().kind());
        client.error = null;
        var unknown = attempt(null, "UNKNOWN");
        assertEquals(OutcomeKind.UNAVAILABLE, adapter.reconcile(unknown).kind());
        client.found = List.of(identity.executionId());
        assertEquals(identity, adapter.reconcile(unknown).identity());
        client.found = List.of(identity.executionId(), identity.executionId());
        assertEquals(OutcomeKind.UNAVAILABLE, adapter.reconcile(unknown).kind());
        assertEquals(1, client.calls.size());
    }

    @Test
    void malformedRegistryScope() {
        registry.put("resourceArn", "wrong");
        var wrapped = assertThrows(com.fasterxml.jackson.databind.exc.ValueInstantiationException.class,
                () -> json.treeToValue(registry, AuthorizedTarget.class));
        assertInstanceOf(IllegalArgumentException.class, wrapped.getCause());
    }

    @ParameterizedTest
    @ValueSource(strings = {"arn:aws:ecs:us-east-1:111122223333:cluster/demo/other",
            "arn:aws:ecs:us-east-1:111122223333:task/demo"})
    void invalidCluster(String cluster) {
        registry.put("resourceArn", cluster);
        assertThrows(IllegalArgumentException.class, () -> adapter.validateTarget(json.treeToValue(registry, AuthorizedTarget.class)));
    }

    @ParameterizedTest
    @ValueSource(strings = {"demo", "demo:0", "demo:latest", "demo:-1"})
    void pinnedRevision(String family) {
        ((ObjectNode) registry.get("configuration")).put("taskDefinitionArn", config.definition().replace("demo:7", family));
        assertThrows(IllegalArgumentException.class, () -> adapter.validateTarget(json.treeToValue(registry, AuthorizedTarget.class)));
    }

    @Test
    void missingRequirementsAndOverridesRejected() {
        ((ObjectNode) registry.get("configuration")).remove("requiredContainers");
        assertThrows(IllegalArgumentException.class, () -> adapter.validateTarget(json.treeToValue(registry, AuthorizedTarget.class)));
        assertThrows(IllegalArgumentException.class, () -> adapter.parameters(target, json.createObjectNode().put("command", "unsafe")));
    }

    @Test
    void lifecycleAndRequiredExits() {
        assertEquals(Status.RUNNING, observe().status());
        client.task = task.toBuilder().lastStatus("PENDING").build();
        assertEquals(OutcomeKind.NO_CHANGE, observe().kind());
        var stopped = task.toBuilder().lastStatus("STOPPED").stopCode("EssentialContainerExited");
        var main = Container.builder().name("main").exitCode(0).build();
        var audit = Container.builder().name("audit");
        client.task = stopped.containers(main).build();
        assertEquals(OutcomeKind.UNAVAILABLE, observe().kind());
        client.task = stopped.containers(main, audit.build()).build();
        assertEquals(OutcomeKind.UNAVAILABLE, observe().kind());
        client.task = stopped.containers(main, audit.exitCode(1).build()).build();
        assertEquals(Status.FAILED, observe().status());
        assertEquals(1, observe().evidence().facts().get("exit1"));
        client.task = stopped.containers(main, audit.exitCode(0).build()).build();
        assertEquals(Status.SUCCEEDED, observe().status());
        client.task = stopped.stopCode("TaskFailedToStart").build();
        assertEquals(Status.FAILED, observe().status());
    }

    @Test
    void cancellationRequiresLaterProof() {
        var active = attempt(identity, "RUNNING");
        assertEquals(OutcomeKind.NO_CHANGE, adapter.cancel(active).kind());
        assertEquals(identity.executionId(), client.stop.task());
        assertEquals(config.cluster(), client.stop.cluster());
        assertEquals(Status.RUNNING, observe().status());
        client.stopDenied = true;
        assertEquals(OutcomeKind.UNAVAILABLE, adapter.cancel(active).kind());
        client.task = task.toBuilder().lastStatus("STOPPED").stopCode("UserInitiated").build();
        assertEquals(Status.CANCELLED, observe().status());
    }

    @Test
    void mismatchedIdentityBlocksStop() {
        var foreign = new ScopedNativeIdentity("999999999999", target.region(), config.cluster(), identity.executionId());
        assertEquals(OutcomeKind.UNAVAILABLE, adapter.cancel(attempt(foreign, "RUNNING")).kind());
        client.task = task.toBuilder().startedBy("another").build();
        assertEquals(OutcomeKind.UNAVAILABLE, adapter.cancel(attempt(identity, "RUNNING")).kind());
        client.task = task.toBuilder().taskArn(identity.executionId().replace("aaaa", "bbbb")).build();
        assertEquals(OutcomeKind.UNAVAILABLE, observe().kind());
        assertNull(client.stop);
    }

    @Test
    void expiredReplayAndUnauthorizedTargetsNeverReachEcs() throws Exception {
        var stale = new Attempt<>(command, target, config, task.startedBy(), Instant.now().minusSeconds(3600),
                null, "PENDING");
        assertEquals(Disposition.UNCERTAIN, adapter.submit(stale).disposition());
        registry.put("tenantId", "foreign");
        target = json.treeToValue(registry, AuthorizedTarget.class);
        assertThrows(IllegalArgumentException.class, this::submit);
        assertTrue(client.calls.isEmpty());
    }

    @Test
    void successfulExitWinsCancellationRace() {
        client.stopDenied = true;
        client.task = task.toBuilder().lastStatus("STOPPED").stopCode("EssentialContainerExited")
                .containers(Container.builder().name("main").exitCode(0).build(),
                        Container.builder().name("audit").exitCode(0).build()).build();
        assertEquals(Status.SUCCEEDED, adapter.cancel(attempt(identity, "RUNNING")).status());
        assertNull(client.stop);
    }

    @Test
    void rawEventBridgeProgressPreservesAttemptBinding() {
        var detail = (ObjectNode) event.get("detail");
        detail.put("lastStatus", "RUNNING");
        detail.remove("stopCode");
        detail.withArray("containers").forEach(container -> ((ObjectNode) container).remove("exitCode"));
        var progress = adapter.decode(target, event);
        assertEquals(command.jobRunId(), progress.jobRunId());
        assertEquals(command.attemptId(), progress.attemptId());
        assertEquals(task.startedBy(), progress.correlationToken());
        assertEquals(identity, progress.outcome().identity());
        assertEquals(Status.RUNNING, progress.outcome().status());
        assertEquals("ECS_EVENT", progress.outcome().evidence().source());
        var wrapped = json.createObjectNode().put("Type", "Notification").put("Message", event.toString());
        assertThrows(IllegalArgumentException.class, () -> adapter.decode(target, wrapped));
    }

    @Test
    void stoppedEventNeedsRequiredExitEvidence() {
        ((ObjectNode) event.at("/detail/containers/1")).remove("exitCode");
        assertThrows(IllegalArgumentException.class, () -> adapter.decode(target, event));
    }

    @Test
    void scopedEventAndPolicy() throws Exception {
        assertEquals(Status.SUCCEEDED, adapter.decode(target, event).outcome().status());
        event.put("region", "eu-west-1");
        assertThrows(IllegalArgumentException.class, () -> adapter.decode(target, event));
        var policy = json.readTree(EcsConfiguration.policy(config));
        assertEquals(config.definition(), policy.at("/Statement/0/Resource").textValue());
        assertEquals(config.roles().getFirst(), policy.at("/Statement/3/Resource/0").textValue());
    }

    private static class Fake implements EcsClient {
        final List<RunTaskRequest> calls = new ArrayList<>();
        RuntimeException error;
        RunTaskResponse response;
        Task task;
        List<String> found = List.of();
        StopTaskRequest stop;
        boolean stopDenied;

        public String serviceName() { return "ecs"; }
        public void close() {}

        public RunTaskResponse runTask(RunTaskRequest request) {
            calls.add(request);
            if (error != null) throw error;
            return response;
        }

        public ListTasksResponse listTasks(ListTasksRequest request) {
            assertEquals(task.startedBy(), request.startedBy());
            return ListTasksResponse.builder().taskArns(found).build();
        }

        public DescribeTasksResponse describeTasks(DescribeTasksRequest request) {
            if (error != null) throw error;
            return DescribeTasksResponse.builder().tasks(task).build();
        }

        public StopTaskResponse stopTask(StopTaskRequest request) {
            if (stopDenied) throw EcsException.builder().statusCode(403).build();
            stop = request;
            return StopTaskResponse.builder().build();
        }
    }
}

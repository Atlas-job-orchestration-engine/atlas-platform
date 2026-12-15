package io.atlas.aws.ecs;

import io.atlas.platform.contracts.*;
import java.time.Instant;
import java.util.UUID;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.io.File;
import software.amazon.awssdk.services.ecs.EcsClient;
import software.amazon.awssdk.services.ecs.model.*;
import software.amazon.awssdk.auth.credentials.ProcessCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.retries.StandardRetryStrategy;

public class Demo {
    public static void main(String[] args) throws Exception {
        if (args.length != 2 || !"--run-public-demo".equals(args[0])
                || !args[1].matches("[a-zA-Z0-9_-]{1,64}")) {
            throw new IllegalArgumentException("Expected --run-public-demo <approved-profile>");
        }
        var json = ContractJson.mapper();
        var target = json.readValue(new File("target.json"), AuthorizedTarget.class);
        var command = json.readValue(new File("request.json"), ExecutionCommand.class);
        try (var credentials = ProcessCredentialsProvider.builder()
                .command("aws configure export-credentials --profile " + args[1] + " --format process").build();
             var client = EcsClient.builder().region(Region.of(target.region())).credentialsProvider(credentials)
                .overrideConfiguration(c -> c.apiCallTimeout(Duration.ofSeconds(20))
                        .retryStrategy(StandardRetryStrategy.builder().maxAttempts(1).build()))
                .build()) {
            var adapter = new EcsAdapter(t -> new EcsClient() {
                public String serviceName() { return "ecs"; }
                public void close() {}
                public RunTaskResponse runTask(RunTaskRequest request) {
                    var vpc = request.networkConfiguration().awsvpcConfiguration().toBuilder()
                        .assignPublicIp(AssignPublicIp.ENABLED).build();
                    return client.runTask(request.toBuilder()
                            .networkConfiguration(n -> n.awsvpcConfiguration(vpc)).build());
                }

                public DescribeTasksResponse describeTasks(DescribeTasksRequest request) {
                    var response = client.describeTasks(request);
                    for (var task : response.tasks()) {
                        System.out.println(Instant.now() + " ECS " + task.lastStatus() + " " + task.stopCodeAsString());
                    }
                    return response;
                }
            });
            var parameters = adapter.parameters(target, command.parameters());
            var binding = json.writeValueAsString(command.attemptBinding());
            var token = UUID.nameUUIDFromBytes(binding.getBytes(StandardCharsets.UTF_8)).toString();
            var now = Instant.now();
            System.out.println(now + " attempt " + token);
            var receipt = adapter.submit(new NativeAdapter.Attempt<>(command, target, parameters, token, now, null,"PENDING"));
            System.out.println(receipt);
            if (receipt.identity() == null) throw new IllegalStateException("Check receipt before retrying");
            var attempt = new NativeAdapter.Attempt<>(command, target, parameters, token, now, receipt.identity(),"SUBMITTED");
            for (int i = 0; i < 60; i++) {
                Thread.sleep(5000);
                var result = adapter.observe(attempt);
                System.out.println(result);
                if (result.isTerminal()) {
                    if (result.status() == NativeObservationAdapter.Status.SUCCEEDED) return;
                    throw new IllegalStateException("Task ended with " + result.status());
                }
            }
            throw new IllegalStateException("Polling timed out. Check the original task before retrying.");
        }
    }
}

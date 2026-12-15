package io.atlas.aws.ecs;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.atlas.aws.auth.AwsSignedTransport;
import io.atlas.platform.contracts.AuthorizedTarget;
import io.atlas.platform.contracts.ContractJson;
import io.atlas.platform.contracts.WorkerRoute;
import io.atlas.platform.runtime.NativeEventIngress;
import io.atlas.platform.runtime.TargetRegistry;
import io.atlas.platform.runtime.WorkerRuntime;
import java.net.URI;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;
import software.amazon.awssdk.auth.credentials.ProcessCredentialsProvider;
import software.amazon.awssdk.http.apache.ApacheHttpClient;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.retries.StandardRetryStrategy;
import software.amazon.awssdk.services.ecs.EcsClient;
import software.amazon.awssdk.services.ecs.model.*;

/** Isolated public-subnet demo. Production workers use EcsConfiguration and the shared SQS poller. */
@Configuration
@EnableAutoConfiguration
@Import(WorkerRuntime.class)
public class EventRun {
    private static final ObjectMapper JSON = ContractJson.mapper();
    private final AtomicBoolean launched = new AtomicBoolean();

    @Bean
    WorkerRoute route() {
        return WorkerRoute.aws("ecs", "ECS_RUN_TASK");
    }

    @Bean
    ProcessCredentialsProvider credentials() {
        String profile = System.getenv("ATLAS_DEMO_PROFILE");
        if (profile == null || !profile.matches("[A-Za-z0-9_-]{1,64}")) {
            throw new IllegalArgumentException("Set ATLAS_DEMO_PROFILE");
        }
        return ProcessCredentialsProvider.builder()
                .command("aws configure export-credentials --profile " + profile + " --format process").build();
    }

    @Bean
    EcsAdapter adapter(ProcessCredentialsProvider credentials) {
        String group = System.getenv("ATLAS_DEMO_GROUP");
        if (group == null || !group.matches("[A-Za-z0-9_.-]{1,128}:[A-Za-z0-9_.-]{1,128}")) {
            throw new IllegalArgumentException("Set ATLAS_DEMO_GROUP to jobRunId:attemptId");
        }
        return new EcsAdapter(target -> new EcsClient() {
            private final EcsClient client = EcsClient.builder().region(Region.of(target.region()))
                    .credentialsProvider(credentials)
                    .overrideConfiguration(config -> config.apiCallTimeout(Duration.ofSeconds(15))
                            .retryStrategy(StandardRetryStrategy.builder().maxAttempts(1).build())).build();

            public void close() { client.close(); }
            public String serviceName() { return "ecs"; }

            public RunTaskResponse runTask(RunTaskRequest request) {
                if (!group.equals(request.group()) || !launched.compareAndSet(false, true)) {
                    throw new IllegalStateException("Only one approved sandbox attempt is allowed");
                }
                var vpc = request.networkConfiguration().awsvpcConfiguration().toBuilder()
                        .assignPublicIp(AssignPublicIp.ENABLED).build();
                return client.runTask(request.toBuilder().networkConfiguration(n -> n.awsvpcConfiguration(vpc)).build());
            }

            public DescribeTasksResponse describeTasks(DescribeTasksRequest request) {
                return client.describeTasks(request);
            }
        });
    }

    private static JsonNode call(AwsSignedTransport transport, ProcessCredentialsProvider credentials,
                                 AuthorizedTarget target, URI endpoint, String operation, Object request) throws Exception {
        var headers = Map.of("Content-Type", "application/x-amz-json-1.0", "X-Amz-Target", "AmazonSQS." + operation);
        var result = transport.post("sqs", target.region(), endpoint, headers, JSON.writeValueAsBytes(request),
                credentials.resolveCredentials(), Duration.ofSeconds(10), 524288);
        if (result.status() != 200 || result.truncated()) {
            throw new IllegalStateException("SQS " + operation + " failed, HTTP " + result.status());
        }
        return JSON.readTree(result.body());
    }

    public static void main(String[] args) throws Exception {
        if (!"YES".equals(System.getenv("ATLAS_RUN_PUBLIC_DEMO"))) {
            throw new IllegalStateException("Set ATLAS_RUN_PUBLIC_DEMO=YES only for an approved sandbox");
        }
        try (var context = SpringApplication.run(EventRun.class, args);
             var http = ApacheHttpClient.builder().build();
             var transport = new AwsSignedTransport(http)) {
            var targets = context.getBean(TargetRegistry.class).targets();
            if (targets.size() != 1) throw new IllegalArgumentException("Use one dedicated demo target");
            var target = targets.getFirst();
            var credentials = context.getBean(ProcessCredentialsProvider.class);
            var adapter = context.getBean(EcsAdapter.class);
            var ingress = context.getBean(NativeEventIngress.class);
            String source = adapter.source(target).orElseThrow();
            URI endpoint = URI.create("https://" + AwsSignedTransport.hostname("sqs", target.region(), target.partition()) + "/");
            String url = endpoint + target.accountId() + "/" + source.substring(source.lastIndexOf(':') + 1);
            Instant end = Instant.now().plusSeconds(500);
            while (Instant.now().isBefore(end)) {
                var request = Map.of("QueueUrl", url, "WaitTimeSeconds", 4, "VisibilityTimeout", 30, "MaxNumberOfMessages", 1);
                var messages = call(transport, credentials, target, endpoint, "ReceiveMessage", request);
                for (var message : messages.path("Messages")) {
                    var event = adapter.decode(target, JSON.readTree(message.required("Body").textValue()));
                    var decision = ingress.accept(target, source, event);
                    System.out.println(event.eventId() + " " + event.outcome().nativeStatus() + " " + decision);
                    var ack = Map.of("QueueUrl", url, "ReceiptHandle", message.required("ReceiptHandle").textValue());
                    call(transport, credentials, target, endpoint, "DeleteMessage", ack);
                }
            }
        }
    }
}

package io.atlas.aws.ecs;

import io.atlas.aws.auth.AwsSignedTransport;
import io.atlas.aws.auth.AwsTargetClients;
import io.atlas.aws.events.SqsEventPoller;
import io.atlas.platform.runtime.NativeEventIngress;
import io.atlas.platform.runtime.TargetRegistry;
import java.time.Duration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;
import software.amazon.awssdk.http.SdkHttpClient;
import software.amazon.awssdk.http.apache.ApacheHttpClient;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.retries.StandardRetryStrategy;
import software.amazon.awssdk.services.ecs.EcsClient;

@Configuration(proxyBeanMethods = false)
@Profile("native")
class EcsConfiguration {
    @Bean
    SdkHttpClient http() {
        return ApacheHttpClient.builder().maxConnections(8).connectionTimeout(Duration.ofSeconds(2))
                .connectionAcquisitionTimeout(Duration.ofSeconds(2)).socketTimeout(Duration.ofSeconds(8)).build();
    }

    @Bean
    AwsTargetClients credentials(SdkHttpClient http) {
        return new AwsTargetClients(http);
    }

    @Bean
    AwsSignedTransport transport(SdkHttpClient http) {
        return new AwsSignedTransport(http);
    }

    @Bean
    SqsEventPoller events(TargetRegistry registry, EcsAdapter adapter, NativeEventIngress ingress,
                          AwsTargetClients clients, AwsSignedTransport transport) {
        return new SqsEventPoller(registry, adapter, ingress, clients, transport);
    }

    @Bean
    EcsAdapter ecsAdapter(SdkHttpClient http, AwsTargetClients clients) {
        return new EcsAdapter(target -> {
            String policy = policy(EcsTarget.parse(target));
            return EcsClient.builder().region(Region.of(target.region())).httpClient(http)
                    .credentialsProvider(() -> clients.credentials(target, policy))
                    .overrideConfiguration(config -> config.apiCallTimeout(Duration.ofSeconds(15))
                            .retryStrategy(StandardRetryStrategy.builder().maxAttempts(1).build()))
                    .build();
        });
    }

    static String policy(EcsTarget target) {
        return """
                {"Version":"2012-10-17","Statement":[
                  {"Effect":"Allow","Action":"ecs:RunTask","Resource":"%s",
                   "Condition":{"ArnEquals":{"ecs:cluster":"%s"}}},
                  {"Effect":"Allow","Action":["ecs:DescribeTasks","ecs:StopTask"],"Resource":"%s*"},
                  {"Effect":"Allow","Action":"ecs:ListTasks","Resource":"*",
                   "Condition":{"ArnEquals":{"ecs:cluster":"%s"}}},
                  {"Effect":"Allow","Action":"iam:PassRole","Resource":["%s"],
                   "Condition":{"StringEquals":{"iam:PassedToService":"ecs-tasks.amazonaws.com"}}}
                ]}
                """.formatted(target.definition(), target.cluster(), target.taskPrefix(), target.cluster(),
                        String.join("\",\"", target.roles()));
    }
}

package io.atlas.aws.lambda;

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

@Configuration(proxyBeanMethods = false)
@Profile("native")
public class LambdaNativeInfrastructure {
    @Bean(destroyMethod = "close")
    SdkHttpClient awsHttpClient() {
        return ApacheHttpClient.builder().maxConnections(8).connectionTimeout(Duration.ofSeconds(2))
                .connectionAcquisitionTimeout(Duration.ofSeconds(2)).socketTimeout(Duration.ofSeconds(32)).build();
    }

    @Bean(destroyMethod = "close")
    AwsSignedTransport awsSignedTransport(SdkHttpClient client) {
        return new AwsSignedTransport(client);
    }

    @Bean
    AwsTargetClients awsTargetClients(SdkHttpClient client) {
        return new AwsTargetClients(client);
    }

    @Bean
    LambdaInvokeClient lambdaInvokeClient(AwsTargetClients clients, AwsSignedTransport transport) {
        return LambdaInvokeClient.aws(clients, transport);
    }

    @Bean
    SqsEventPoller sqsEventPoller(TargetRegistry registry, LambdaAdapter adapter, NativeEventIngress ingress,
            AwsTargetClients clients, AwsSignedTransport transport) {
        return new SqsEventPoller(registry, adapter, ingress, clients, transport);
    }
}

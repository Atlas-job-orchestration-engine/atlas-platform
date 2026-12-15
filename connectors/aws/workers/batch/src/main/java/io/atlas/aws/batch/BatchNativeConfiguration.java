package io.atlas.aws.batch;

import io.atlas.aws.auth.AwsTargetClients;
import io.atlas.platform.contracts.AuthorizedTarget;
import java.time.Duration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.http.SdkHttpClient;
import software.amazon.awssdk.http.apache.ApacheHttpClient;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.retries.StandardRetryStrategy;
import software.amazon.awssdk.services.batch.BatchClient;

@Configuration(proxyBeanMethods = false)
@Profile("native")
class BatchNativeConfiguration {
    @Bean(destroyMethod = "close")
    SdkHttpClient awsHttpClient() {
        return ApacheHttpClient.builder().maxConnections(8).connectionTimeout(Duration.ofSeconds(2))
                .connectionAcquisitionTimeout(Duration.ofSeconds(2)).socketTimeout(Duration.ofSeconds(5)).build();
    }

    @Bean
    BatchAdapter adapter(SdkHttpClient http) {
        var clients = new AwsTargetClients(http);
        return new BatchAdapter((target, policy) -> {
            var credentials = clients.credentials(target, policy);
            return client(http, target, () -> credentials);
        });
    }

    static BatchClient client(SdkHttpClient http, AuthorizedTarget target, AwsCredentialsProvider provider) {
        // Shared HTTP pool. The ledger schedules subsequent reads. Never replay an ambiguous write.
        return BatchClient.builder().httpClient(http).region(Region.of(target.region())).credentialsProvider(provider)
                .overrideConfiguration(c -> c.apiCallTimeout(Duration.ofSeconds(9))
                        .apiCallAttemptTimeout(Duration.ofSeconds(8))
                        .retryStrategy(StandardRetryStrategy.builder().maxAttempts(1).build())).build();
    }
}

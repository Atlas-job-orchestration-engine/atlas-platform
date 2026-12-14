package io.atlas.aws.lambdasync;

import io.atlas.aws.lambda.LambdaAdapter;
import io.atlas.aws.lambda.LambdaInvokeClient;
import io.atlas.aws.lambda.LambdaNativeInfrastructure;
import io.atlas.platform.contracts.WorkerRoute;
import io.atlas.platform.runtime.WorkerRuntime;
import io.atlas.platform.testkit.SimulatedProvider;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.context.annotation.Profile;

@SpringBootApplication
@Import({WorkerRuntime.class, LambdaNativeInfrastructure.class})
public class LambdaSyncWorker {

    public static void main(String[] args) {
        SpringApplication.run(LambdaSyncWorker.class, args);
    }

    @Bean
    WorkerRoute workerRoute() {
        return WorkerRoute.aws("lambda-sync", "LAMBDA_SYNC");
    }

    @Bean
    @Profile("native")
    LambdaAdapter lambdaAdapter(LambdaInvokeClient client) {
        return new LambdaAdapter(LambdaAdapter.Mode.SYNC, client);
    }

    @Bean
    @Profile("local-simulator")
    SimulatedProvider simulatedProvider() {
        return new SimulatedProvider();
    }
}

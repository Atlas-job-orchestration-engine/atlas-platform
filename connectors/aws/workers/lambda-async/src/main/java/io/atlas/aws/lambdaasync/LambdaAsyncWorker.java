package io.atlas.aws.lambdaasync;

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
public class LambdaAsyncWorker {

    public static void main(String[] args) {
        SpringApplication.run(LambdaAsyncWorker.class, args);
    }

    @Bean
    WorkerRoute workerRoute() {
        return WorkerRoute.aws("lambda-async", "LAMBDA_ASYNC");
    }

    @Bean
    @Profile("native")
    LambdaAdapter lambdaAdapter(LambdaInvokeClient client) {
        return new LambdaAdapter(LambdaAdapter.Mode.ASYNC, client);
    }

    @Bean
    @Profile("local-simulator")
    SimulatedProvider simulatedProvider() {
        return new SimulatedProvider();
    }
}

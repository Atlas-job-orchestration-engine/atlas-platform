package io.atlas.aws.lambdaasync;

import io.atlas.platform.contracts.WorkerRoute;
import io.atlas.platform.runtime.WorkerRuntime;
import io.atlas.platform.testkit.SimulatedProvider;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.context.annotation.Profile;

@SpringBootApplication
@Import(WorkerRuntime.class)
public class LambdaAsyncWorker {

    public static void main(String[] args) {
        SpringApplication.run(LambdaAsyncWorker.class, args);
    }

    @Bean
    WorkerRoute workerRoute() {
        return WorkerRoute.aws("lambda-async", "LAMBDA_ASYNC");
    }

    @Bean
    @Profile("local-simulator")
    SimulatedProvider simulatedProvider() {
        return new SimulatedProvider();
    }
}

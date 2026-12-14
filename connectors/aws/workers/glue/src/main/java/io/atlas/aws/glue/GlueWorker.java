package io.atlas.aws.glue;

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
public class GlueWorker {

    public static void main(String[] args) {
        SpringApplication.run(GlueWorker.class, args);
    }

    @Bean
    WorkerRoute workerRoute() {
        return WorkerRoute.aws("glue", "GLUE_ETL_JOB");
    }

    @Bean
    @Profile("local-simulator")
    SimulatedProvider simulatedProvider() {
        return new SimulatedProvider();
    }
}

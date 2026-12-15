package io.atlas.platform.runtime;

import io.atlas.platform.contracts.NativeAdapter;
import io.atlas.platform.contracts.NativeEventDecoder;
import org.springframework.beans.factory.ObjectProvider;
import io.atlas.platform.contracts.WorkerRoute;
import java.io.IOException;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;

@Configuration(proxyBeanMethods = false)
@Profile("native")
class NativeWorkerConfiguration {
    @Bean
    NativeEventLookup nativeEventLookup(WorkerLedger ledger) {
        return ledger::findEventBinding;
    }

    @Bean
    TargetRegistry targetRegistry(@Value("${atlas.native.registry-file:}") String path,
            @Value("${atlas.native.registry-json:}") String json, WorkerRoute route, NativeAdapter<?> adapter)
            throws IOException {
        return new TargetRegistry(path, json, route, adapter);
    }

    @Bean
    NativeEventIngress nativeEventIngress(WorkerLedger ledger, ObjectProvider<NativeEventDecoder> decoder) {
        return new NativeEventIngress(ledger, decoder.getIfAvailable());
    }
}

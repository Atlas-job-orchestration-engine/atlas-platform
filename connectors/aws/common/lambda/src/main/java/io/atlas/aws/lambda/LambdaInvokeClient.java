package io.atlas.aws.lambda;

import io.atlas.aws.auth.AwsSignedTransport;
import io.atlas.aws.auth.AwsTargetClients;
import io.atlas.platform.contracts.AuthorizedTarget;
import java.io.IOException;
import java.net.URI;
import java.time.Duration;
import java.util.Map;

@FunctionalInterface
public interface LambdaInvokeClient {
    AwsSignedTransport.Response invoke(AuthorizedTarget target, String invocationType, byte[] payload, Duration timeout)
            throws IOException;

    static LambdaInvokeClient aws(AwsTargetClients clients, AwsSignedTransport transport) {
        return (target, invocationType, payload, timeout) -> {
            String policy = """
                    {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"lambda:InvokeFunction",
                    "Resource":"%s"}]}
                    """.formatted(target.resourceArn());
            var endpoint = URI.create("https://" + AwsSignedTransport.hostname("lambda", target.region(), target.partition())
                    + "/2015-03-31/functions/" + target.resourceArn() + "/invocations");
            return transport.post("lambda", target.region(), endpoint,
                    Map.of("Content-Type", "application/json", "X-Amz-Invocation-Type", invocationType,
                            "X-Amz-Log-Type", "None"), payload, clients.credentials(target, policy), timeout,
                    32 * 1024);
        };
    }
}

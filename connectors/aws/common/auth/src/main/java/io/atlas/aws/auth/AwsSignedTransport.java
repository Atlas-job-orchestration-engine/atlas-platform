package io.atlas.aws.auth;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import software.amazon.awssdk.http.HttpExecuteRequest;
import software.amazon.awssdk.http.SdkHttpClient;
import software.amazon.awssdk.http.SdkHttpFullRequest;
import software.amazon.awssdk.http.SdkHttpMethod;
import software.amazon.awssdk.http.auth.aws.signer.AwsV4HttpSigner;
import software.amazon.awssdk.identity.spi.AwsCredentialsIdentity;

/** Bounded SDK v2 HTTP and SigV4 transport. Each call makes at most one service request. */
public final class AwsSignedTransport implements AutoCloseable {
    private final SdkHttpClient client;
    private final AwsV4HttpSigner signer = AwsV4HttpSigner.create();
    private final ScheduledThreadPoolExecutor deadline = new ScheduledThreadPoolExecutor(1, task -> {
        var thread = new Thread(task, "atlas-aws-request-deadline");
        thread.setDaemon(true);
        return thread;
    });

    public record Response(int status, Map<String, List<String>> headers, byte[] body, boolean truncated) {
        public String header(String name) {
            return headers.entrySet().stream().filter(entry -> entry.getKey().equalsIgnoreCase(name))
                    .flatMap(entry -> entry.getValue().stream()).findFirst().orElse(null);
        }
    }

    public AwsSignedTransport(SdkHttpClient client) {
        this.client = client;
        deadline.setRemoveOnCancelPolicy(true);
    }

    public Response post(String service, String region, URI endpoint, Map<String, String> headers,
            byte[] payload, AwsCredentialsIdentity credentials, Duration timeout, int maxResponse) throws IOException {
        var request = SdkHttpFullRequest.builder().method(SdkHttpMethod.POST).uri(endpoint);
        headers.forEach(request::putHeader);
        request.putHeader("Content-Length", Integer.toString(payload.length));
        var signed = signer.sign(input -> input.request(request.build()).identity(credentials)
                .payload(() -> new ByteArrayInputStream(payload))
                .putProperty(AwsV4HttpSigner.SERVICE_SIGNING_NAME, service)
                .putProperty(AwsV4HttpSigner.REGION_NAME, region));
        var call = client.prepareRequest(HttpExecuteRequest.builder().request(signed.request())
                .contentStreamProvider(signed.payload().orElseThrow()).build());
        var abort = deadline.schedule(call::abort, timeout.toMillis(), TimeUnit.MILLISECONDS);
        try {
            var response = call.call();
            byte[] body;
            var responseBody = response.responseBody();
            if (responseBody.isPresent()) {
                try (var stream = responseBody.get()) {
                    try {
                        body = stream.readNBytes(maxResponse + 1);
                    } catch (IOException unavailable) {
                        throw new IOException("AWS_RESPONSE_UNAVAILABLE");
                    }
                    if (body.length > maxResponse) {
                        stream.abort();
                        body = new byte[0];
                        return new Response(response.httpResponse().statusCode(), response.httpResponse().headers(),
                                body, true);
                    }
                }
            } else {
                body = new byte[0];
            }
            return new Response(response.httpResponse().statusCode(), response.httpResponse().headers(), body, false);
        } finally {
            abort.cancel(false);
        }
    }

    public static String hostname(String service, String region, String partition) {
        return service + "." + region + (partition.equals("aws-cn") ? ".amazonaws.com.cn" : ".amazonaws.com");
    }

    @Override
    public void close() {
        deadline.shutdownNow();
    }
}

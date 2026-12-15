package io.atlas.aws.ec2ssm;

import com.fasterxml.jackson.databind.node.ObjectNode;
import software.amazon.awssdk.services.ssm.SsmClient;
import software.amazon.awssdk.services.ssm.model.*;
import software.amazon.awssdk.core.exception.SdkClientException;
import io.atlas.platform.contracts.NativeAdapter;
import io.atlas.platform.contracts.NativeExecutionAdapter.Disposition;
import io.atlas.platform.contracts.NativeObservationAdapter.Status;
import java.time.Instant;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import software.amazon.awssdk.auth.credentials.ProfileCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.sts.StsClient;
import static org.junit.jupiter.api.Assertions.*;

@EnabledIfEnvironmentVariable(named = "ATLAS_SSM_SANDBOX", matches = "LOSS")
class SsmResponseLossTest {
    @Test
    void loseReceiptAfterRealSubmission() throws Exception {
        var config = new SsmNativeConfiguration();
        try (var profile = ProfileCredentialsProvider.create("default");
             var http = config.awsHttpClient();
             var sts = StsClient.builder().credentialsProvider(profile).httpClient(http)
                     .region(Region.AP_SOUTHEAST_2).build()) {
            String account = System.getenv("ATLAS_SANDBOX_ACCOUNT");
            assertTrue(account != null && account.matches("[0-9]{12}"));
            assertEquals("arn:aws:iam::" + account + ":user/local_cli", sts.getCallerIdentity().arn());
            String region = "ap-southeast-2";
            var f = new Fixture();
            ((ObjectNode) f.binding.path("configuration")).put("eventQueueArn",
                    "arn:aws:sqs:" + region + ":" + account + ":atlas-m3-ec2-ssm-events-v1");
            f.binding.put("accountId", account).put("region", region)
                    .put("roleArn", "arn:aws:iam::" + account + ":role/fixture-unused");
            String node = System.getenv("ATLAS_SANDBOX_NODE");
            assertTrue(node != null && node.matches("i-[a-f0-9]{17}"));
            f.binding.put("resourceArn", "arn:aws:ec2:" + region + ":" + account + ":instance/" + node);
            // Only the test observer sees the response. No lookup by name or comment is authorized.
            try (var real = SsmNativeConfiguration.client(http, f.target(), profile)) {
                var lost = new SsmClient() {
                    int calls;
                    String id;
                    @Override public String serviceName() { return real.serviceName(); }
                    @Override public void close() {}
                    @Override public SendCommandResponse sendCommand(SendCommandRequest request) {
                        assertEquals(1, ++calls);
                        id = real.sendCommand(request).command().commandId();
                        System.out.println("lost attempt=" + f.token + " observerId=" + id);
                        throw SdkClientException.create("INJECTED_RECEIPT_LOSS");
                    }
                };
                var worker = new SsmAdapter((t, policy) -> lost);
                var attempt = f.attempt(null);
                var receipt = worker.submit(attempt);
                assertEquals(Disposition.UNCERTAIN, receipt.disposition());
                assertNull(receipt.identity());
                assertEquals(NativeAdapter.OutcomeKind.UNAVAILABLE, worker.reconcile(attempt).kind());
                assertEquals(NativeAdapter.OutcomeKind.UNAVAILABLE, worker.cancel(attempt).kind());
                assertEquals(1, lost.calls);
                assertNotNull(lost.id);
                var observer = new SsmAdapter((t, policy) -> SsmNativeConfiguration.client(http, t, profile));
                var deadline = Instant.now().plusSeconds(100);
                NativeAdapter.Outcome observed;
                do {
                    Thread.sleep(4000);
                    observed = observer.reconcile(f.attempt(lost.id));
                } while (!observed.isTerminal() && Instant.now().isBefore(deadline));
                assertEquals(Status.SUCCEEDED, observed.status());
                System.out.println("Independent observer " + observed.nativeStatus() + " " + observed.evidence().facts());
                assertEquals(NativeAdapter.OutcomeKind.UNAVAILABLE, worker.reconcile(attempt).kind());
                assertEquals(1, lost.calls);
            }
        }
    }
}

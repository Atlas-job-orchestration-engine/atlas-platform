package io.atlas.aws.batch;

import com.fasterxml.jackson.databind.node.ObjectNode;
import software.amazon.awssdk.services.batch.BatchClient;
import software.amazon.awssdk.services.batch.model.*;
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

@EnabledIfEnvironmentVariable(named = "ATLAS_BATCH_SANDBOX", matches = "LOSS")
class BatchResponseLossTest {
    @Test
    void loseReceiptAfterRealSubmission() throws Exception {
        var config = new BatchNativeConfiguration();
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
                    "arn:aws:sqs:" + region + ":" + account + ":atlas-m3-batch-events-v1");
            f.binding.put("accountId", account).put("region", region)
                    .put("roleArn", "arn:aws:iam::" + account + ":role/fixture-unused");
            String scope = "arn:aws:batch:" + region + ":" + account + ":";
            f.binding.put("resourceArn", scope + "job-queue/atlas-batch-queue");
            ((ObjectNode) f.binding.path("configuration"))
                    .put("jobDefinitionArn", scope + "job-definition/atlas-batch-job:1")
                    .put("computeEnvironmentArn", scope + "compute-environment/atlas-batch-compute");
            // Only the test observer sees the response. No lookup by name or comment is authorized.
            try (var real = BatchNativeConfiguration.client(http, f.target(), profile)) {
                var lost = new BatchClient() {
                    int calls;
                    String id;
                    @Override public String serviceName() { return real.serviceName(); }
                    @Override public void close() {}
                    @Override public DescribeJobQueuesResponse describeJobQueues(DescribeJobQueuesRequest request) {
                        return real.describeJobQueues(request);
                    }
                    @Override public DescribeComputeEnvironmentsResponse describeComputeEnvironments(
                            DescribeComputeEnvironmentsRequest request) {
                        return real.describeComputeEnvironments(request);
                    }
                    @Override public SubmitJobResponse submitJob(SubmitJobRequest request) {
                        assertEquals(1, ++calls);
                        id = real.submitJob(request).jobId();
                        System.out.println("lost attempt=" + f.token + " observerId=" + id);
                        throw SdkClientException.create("INJECTED_RECEIPT_LOSS");
                    }
                };
                var worker = new BatchAdapter((t, policy) -> lost);
                var attempt = f.attempt(null);
                var receipt = worker.submit(attempt);
                assertEquals(Disposition.UNCERTAIN, receipt.disposition());
                assertNull(receipt.identity());
                assertEquals(NativeAdapter.OutcomeKind.UNAVAILABLE, worker.reconcile(attempt).kind());
                assertEquals(NativeAdapter.OutcomeKind.UNAVAILABLE, worker.cancel(attempt).kind());
                assertEquals(1, lost.calls);
                assertNotNull(lost.id);
                var observer = new BatchAdapter((t, policy) -> BatchNativeConfiguration.client(http, t, profile));
                var deadline = Instant.now().plusSeconds(480);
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

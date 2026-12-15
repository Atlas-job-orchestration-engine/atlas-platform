package io.atlas.aws.batch;

import com.fasterxml.jackson.databind.node.ObjectNode;
import io.atlas.platform.contracts.ContractJson;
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

@EnabledIfEnvironmentVariable(named = "ATLAS_BATCH_SANDBOX", matches = "RUN")
class BatchSandboxTest {
    @Test
    void approvedSandbox() throws Exception {
        var config = new BatchNativeConfiguration();
        try (var profile = ProfileCredentialsProvider.create("default");
             var http = config.awsHttpClient();
             var sts = StsClient.builder().credentialsProvider(profile).httpClient(http)
                     .region(Region.AP_SOUTHEAST_2).build()) {
            String account = System.getenv("ATLAS_SANDBOX_ACCOUNT");
            assertTrue(account != null && account.matches("[0-9]{12}"));
            assertEquals("arn:aws:iam::" + account + ":user/local_cli", sts.getCallerIdentity().arn());
            String region = "ap-southeast-2";
            String scope = "arn:aws:batch:" + region + ":" + account + ":";
            var adapter = new BatchAdapter((t, policy) -> BatchNativeConfiguration.client(http, t, profile));
            var jobs = new java.util.LinkedHashMap<String, Fixture>();
            for (String mode : java.util.List.of("queue", "complete", "active")) {
                Fixture f = new Fixture();
                ((ObjectNode) f.binding.path("configuration")).put("eventQueueArn",
                        "arn:aws:sqs:" + region + ":" + account + ":atlas-m3-batch-events-v1");
                f.binding.put("accountId", account).put("region", region)
                        .put("roleArn", "arn:aws:iam::" + account + ":role/fixture-unused")
                        .put("resourceArn", scope + "job-queue/atlas-batch-queue");
                ((ObjectNode) f.binding.path("configuration"))
                        .put("jobDefinitionArn", scope + "job-definition/atlas-batch-job:1")
                        .put("computeEnvironmentArn", scope + "compute-environment/atlas-batch-compute");
                var receipt = adapter.submit(f.attempt(null));
                assertEquals(Disposition.ACKNOWLEDGED, receipt.disposition(), receipt.nativeStatus());
                String id = receipt.identity().executionId();
                System.out.println(mode + " attempt=" + f.token + " job=" + id);
                jobs.put(id, f);
                if (mode.equals("queue")) {
                    assertEquals(NativeAdapter.OutcomeKind.NO_CHANGE, adapter.cancel(f.attempt(id)).kind());
                }
            }
            var ids = java.util.List.copyOf(jobs.keySet());
            boolean stopped = false;
            var deadline = Instant.now().plusSeconds(720);
            var outcomes = new java.util.HashMap<String, Status>();
            while (Instant.now().isBefore(deadline) && outcomes.size() < jobs.size()) {
                for (String id : ids) {
                    if (outcomes.containsKey(id)) continue;
                    var attempt = jobs.get(id).attempt(id);
                    var result = adapter.reconcile(attempt);
                    if (result.isTerminal()) {
                        outcomes.put(id, result.status());
                        System.out.println(id + " " + result.nativeStatus() + " " + result.status() + " " + result.evidence().facts());
                    } else if (id.equals(ids.get(2)) && result.status() == Status.RUNNING && !stopped) {
                        System.out.println("Terminating running job " + id);
                        assertEquals(NativeAdapter.OutcomeKind.NO_CHANGE, adapter.cancel(attempt).kind());
                        stopped = true;
                    }
                }
                if (outcomes.size() < jobs.size()) Thread.sleep(5000);
            }
            assertTrue(stopped);
            assertEquals(Status.CANCELLED, outcomes.get(ids.get(0)));
            assertEquals(Status.SUCCEEDED, outcomes.get(ids.get(1)));
            assertEquals(Status.CANCELLED, outcomes.get(ids.get(2)));
        }
    }
}

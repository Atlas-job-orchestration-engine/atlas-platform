package io.atlas.aws.ec2ssm;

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

@EnabledIfEnvironmentVariable(named = "ATLAS_SSM_SANDBOX", matches = "RUN")
class SsmSandboxTest {
    @Test
    void approvedSandbox() throws Exception {
        var config = new SsmNativeConfiguration();
        try (var profile = ProfileCredentialsProvider.create("default");
             var http = config.awsHttpClient();
             var sts = StsClient.builder().credentialsProvider(profile).httpClient(http)
                     .region(Region.AP_SOUTHEAST_2).build()) {
            String account = System.getenv("ATLAS_SANDBOX_ACCOUNT");
            assertTrue(account != null && account.matches("[0-9]{12}"));
            assertEquals("arn:aws:iam::" + account + ":user/local_cli", sts.getCallerIdentity().arn());
            String region = "ap-southeast-2";
            String node = System.getenv("ATLAS_SANDBOX_NODE");
            assertTrue(node != null && node.matches("i-[a-f0-9]{17}"));
            var adapter = new SsmAdapter((t, policy) -> SsmNativeConfiguration.client(http, t, profile));
            for (boolean cancel : new boolean[]{false, true}) {
                var f = new Fixture();
                ((ObjectNode) f.binding.path("configuration")).put("eventQueueArn",
                        "arn:aws:sqs:" + region + ":" + account + ":atlas-m3-ec2-ssm-events-v1");
                f.binding.put("accountId", account).put("region", region)
                        .put("roleArn", "arn:aws:iam::" + account + ":role/fixture-unused")
                        .put("resourceArn", "arn:aws:ec2:" + region + ":" + account + ":instance/" + node);
                var receipt = adapter.submit(f.attempt(null));
                assertEquals(Disposition.ACKNOWLEDGED, receipt.disposition(), receipt.nativeStatus());
                String id = receipt.identity().executionId();
                System.out.println("cancel=" + cancel + " attempt=" + f.token + " command=" + id);
                var attempt = f.attempt(id);
                boolean requested = false;
                var deadline = Instant.now().plusSeconds(120);
                NativeAdapter.Outcome result;
                do {
                    Thread.sleep(2000);
                    result = adapter.reconcile(attempt);
                    System.out.println(id + " " + result.kind() + " " + result.nativeStatus());
                    if (cancel && !requested && result.status() == Status.RUNNING) {
                        assertEquals(NativeAdapter.OutcomeKind.NO_CHANGE, adapter.cancel(attempt).kind());
                        requested = true;
                    }
                } while (!result.isTerminal() && Instant.now().isBefore(deadline));
                assertTrue(result.isTerminal());
                System.out.println(result.evidence().facts());
                assertEquals(cancel ? Status.CANCELLED : Status.SUCCEEDED, result.status());
            }
        }
    }
}

package io.atlas.aws.batch;

import software.amazon.awssdk.auth.credentials.AwsSessionCredentials;
import software.amazon.awssdk.services.batch.model.BatchException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import software.amazon.awssdk.auth.credentials.ProfileCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.sts.StsClient;
import static org.junit.jupiter.api.Assertions.*;

@EnabledIfEnvironmentVariable(named = "ATLAS_BATCH_SANDBOX", matches = "READ_IAM")
class BatchReadIamTest {
    @Test
    void allowAndDenySameRead() throws Exception {
        var config = new BatchNativeConfiguration();
        try (var profile = ProfileCredentialsProvider.create("default");
             var http = config.awsHttpClient();
             var sts = StsClient.builder().credentialsProvider(profile).httpClient(http)
                     .region(Region.AP_SOUTHEAST_2).build()) {
            String account = System.getenv("ATLAS_SANDBOX_ACCOUNT");
            assertTrue(account != null && account.matches("[0-9]{12}"));
            assertEquals("arn:aws:iam::" + account + ":user/local_cli", sts.getCallerIdentity().arn());
            String region = "ap-southeast-2";
            String id = System.getenv("ATLAS_BATCH_READ_ID");
            assertTrue(id != null && id.matches("[a-f0-9-]{36}"));
            var fixture = new Fixture();
            fixture.binding.put("accountId", account).put("region", region)
                    .put("roleArn", "arn:aws:iam::" + account + ":role/fixture-unused")
                    .put("resourceArn", "arn:aws:batch:" + region + ":" + account + ":job-queue/atlas-batch-queue");
            for (String effect : new String[]{"Allow", "Deny"}) {
                String policy = """
                        {"Version":"2012-10-17","Statement":[{"Effect":"%s","Action":"batch:DescribeJobs",
                        "Resource":"*","Condition":{"StringEquals":{"aws:RequestedRegion":"ap-southeast-2"}}}]}
                        """.formatted(effect);
                var token = sts.getFederationToken(r -> r.name("atlas-batch-read-" + effect)
                        .durationSeconds(900).policy(policy)).credentials();
                try (var client = BatchNativeConfiguration.client(http, fixture.target(), () -> AwsSessionCredentials.create(
                        token.accessKeyId(), token.secretAccessKey(), token.sessionToken()))) {
                    try {
                        var job = client.describeJobs(r -> r.jobs(id)).jobs().getFirst();
                        assertEquals(id, job.jobId());
                        assertEquals(fixture.target().resourceArn(), job.jobQueue());
                        assertEquals("Allow", effect);
                    } catch (BatchException error) {
                        assertEquals("Deny", effect);
                        String code = error.awsErrorDetails().errorCode();
                        assertTrue("AccessDeniedException".equals(code) || "AccessDenied".equals(code), code);
                    }
                }
            }
        }
    }
}

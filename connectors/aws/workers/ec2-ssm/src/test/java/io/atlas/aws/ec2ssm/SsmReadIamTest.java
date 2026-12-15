package io.atlas.aws.ec2ssm;

import software.amazon.awssdk.auth.credentials.AwsSessionCredentials;
import software.amazon.awssdk.services.ssm.model.SsmException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import software.amazon.awssdk.auth.credentials.ProfileCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.sts.StsClient;
import static org.junit.jupiter.api.Assertions.*;

@EnabledIfEnvironmentVariable(named = "ATLAS_SSM_SANDBOX", matches = "READ_IAM")
class SsmReadIamTest {
    @Test
    void allowAndDenySameRead() throws Exception {
        var config = new SsmNativeConfiguration();
        try (var profile = ProfileCredentialsProvider.create("default");
             var http = config.awsHttpClient();
             var sts = StsClient.builder().credentialsProvider(profile).httpClient(http)
                     .region(Region.AP_SOUTHEAST_2).build()) {
            String account = System.getenv("ATLAS_SANDBOX_ACCOUNT");
            assertTrue(account != null && account.matches("[0-9]{12}"));
            assertEquals("arn:aws:iam::" + account + ":user/local_cli", sts.getCallerIdentity().arn());
            String region = "ap-southeast-2";
            String id = System.getenv("ATLAS_SSM_READ_ID");
            assertTrue(id != null && id.matches("[a-f0-9-]{36}"));
            String node = System.getenv("ATLAS_SANDBOX_NODE");
            assertTrue(node != null && node.matches("i-[a-f0-9]{17}"));
            var fixture = new Fixture();
            fixture.binding.put("accountId", account).put("region", region)
                    .put("roleArn", "arn:aws:iam::" + account + ":role/fixture-unused")
                    .put("resourceArn", "arn:aws:ec2:" + region + ":" + account + ":instance/" + node);
            for (String effect : new String[]{"Allow", "Deny"}) {
                String policy = """
                        {"Version":"2012-10-17","Statement":[{"Effect":"%s","Action":"ssm:GetCommandInvocation",
                        "Resource":"*","Condition":{"StringEquals":{"aws:RequestedRegion":"ap-southeast-2"}}}]}
                        """.formatted(effect);
                var token = sts.getFederationToken(r -> r.name("atlas-ssm-read-" + effect)
                        .durationSeconds(900).policy(policy)).credentials();
                try (var client = SsmNativeConfiguration.client(http, fixture.target(), () -> AwsSessionCredentials.create(
                        token.accessKeyId(), token.secretAccessKey(), token.sessionToken()))) {
                    try {
                        var result = client.getCommandInvocation(r -> r.commandId(id).instanceId(node));
                        assertEquals(id, result.commandId());
                        assertEquals(node, result.instanceId());
                        assertEquals("AWS-RunShellScript", result.documentName());
                        assertEquals("Allow", effect);
                    } catch (SsmException error) {
                        assertEquals("Deny", effect);
                        String code = error.awsErrorDetails().errorCode();
                        assertTrue("AccessDeniedException".equals(code) || "AccessDenied".equals(code), code);
                    }
                }
            }
        }
    }
}

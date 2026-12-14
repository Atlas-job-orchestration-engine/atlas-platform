package io.atlas.aws.auth;

import java.util.Objects;
import java.util.regex.Pattern;
import software.amazon.awssdk.services.sts.StsClient;
import software.amazon.awssdk.services.sts.auth.StsAssumeRoleCredentialsProvider;
import software.amazon.awssdk.services.sts.model.AssumeRoleRequest;

public final class TargetRoleCredentials {
    private static final Pattern ROLE_ARN =
            Pattern.compile("arn:(aws|aws-us-gov|aws-cn):iam::([0-9]{12}):role/[A-Za-z0-9_+=,.@/-]+");
    private static final Pattern SESSION = Pattern.compile("[A-Za-z0-9_+=,.@-]{2,64}");

    private TargetRoleCredentials() {}

    public static StsAssumeRoleCredentialsProvider open(
            StsClient sts, String expectedAccount, String approvedRoleArn, String sessionName, String externalId) {
        var role = ROLE_ARN.matcher(Objects.requireNonNull(approvedRoleArn, "approvedRoleArn"));
        if (!role.matches() || !role.group(2).equals(expectedAccount) || !SESSION.matcher(sessionName).matches()) {
            throw new IllegalArgumentException("Invalid registered target role binding");
        }
        var request = AssumeRoleRequest.builder().roleArn(approvedRoleArn).roleSessionName(sessionName)
                .durationSeconds(900);
        if (externalId != null) {
            request.externalId(externalId);
        }
        return StsAssumeRoleCredentialsProvider.builder().stsClient(sts).refreshRequest(request.build()).build();
    }
}

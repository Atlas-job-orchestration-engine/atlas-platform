package io.atlas.platform.contracts;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.Set;

/** Immutable registry data, supplied by an operator-controlled registry and never by a command. */
public record AuthorizedTarget(
        String tenantId, Set<String> applicationIds, String targetRef, int targetVersion,
        String workerId, int routeVersion, String jobType, String partition, String accountId,
        String region, String resourceArn, String roleArn, String externalIdRef, JsonNode configuration
) {
    public AuthorizedTarget {
        applicationIds = Set.copyOf(applicationIds);
        configuration = configuration.deepCopy();
        if (!tenantId.matches("[A-Za-z0-9_.-]{1,128}") || applicationIds.isEmpty()
                || applicationIds.stream().anyMatch(String::isBlank) || targetRef.isBlank()
                || targetVersion < 1 || routeVersion < 1 || !accountId.matches("[0-9]{12}")
                || !Set.of("aws", "aws-us-gov", "aws-cn").contains(partition)
                || !region.matches("[a-z]{2}(-[a-z0-9]+)+-[0-9]+")
                || !partition.equals(region.startsWith("cn-") ? "aws-cn"
                        : region.startsWith("us-gov-") ? "aws-us-gov" : "aws")
                || !roleArn.startsWith("arn:" + partition + ":iam::" + accountId + ":role/")
                || !roleArn.matches("arn:[a-z-]+:iam::[0-9]{12}:role/[A-Za-z0-9_+=,.@/-]+")
                || !resourceArn.matches("arn:" + partition + ":[a-z0-9-]+:" + region + ":" + accountId
                        + ":[A-Za-z0-9_./:+@=-]+")
                || externalIdRef != null && !externalIdRef.matches("[A-Z][A-Z0-9_]{0,127}")
                || !configuration.isObject()) {
            throw new IllegalArgumentException("INVALID_TARGET_SCOPE");
        }
    }

    @Override
    public JsonNode configuration() {
        return configuration.deepCopy();
    }

    public boolean authorizes(ExecutionCommand command) {
        return tenantId.equals(command.tenantId()) && applicationIds.contains(command.applicationId())
                && targetRef.equals(command.targetRef()) && targetVersion == command.targetVersion()
                && workerId.equals(command.route().workerId()) && routeVersion == command.route().routeVersion()
                && jobType.equals(command.jobType());
    }

    public boolean contains(ScopedNativeIdentity identity) {
        return identity != null && accountId.equals(identity.accountId()) && region.equals(identity.region())
                && resourceArn.equals(identity.resourceScope());
    }
}

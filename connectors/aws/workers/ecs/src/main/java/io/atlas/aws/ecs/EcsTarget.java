package io.atlas.aws.ecs;

import com.fasterxml.jackson.databind.JsonNode;
import io.atlas.aws.events.SqsEventPoller;
import io.atlas.platform.contracts.AuthorizedTarget;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.regex.Pattern;

record EcsTarget(String cluster, String taskPrefix, String definition, List<String> required,
                 List<String> roles, List<String> subnets, List<String> securityGroups, String queue) {
    private static final Set<String> FIELDS = Set.of("taskDefinitionArn", "requiredContainers",
            "passRoleArns", "subnets", "securityGroups", "eventQueueArn");

    static EcsTarget parse(AuthorizedTarget target) {
        String scope = target.region() + ":" + target.accountId() + ":";
        String arn = "arn:" + target.partition() + ":";
        String ecs = arn + "ecs:" + scope;
        String cluster = target.resourceArn();
        JsonNode config = target.configuration();
        check("aws-ecs".equals(target.workerId()) && "ECS_RUN_TASK".equals(target.jobType())
                && target.routeVersion() == 1 && cluster.matches(ecs + "cluster/[A-Za-z0-9_-]{1,255}"));
        config.fieldNames().forEachRemaining(key -> check(FIELDS.contains(key)));
        String prefix = ecs + "task/" + cluster.substring(cluster.lastIndexOf('/') + 1) + "/";
        check(prefix.length() + 32 <= 256);
        String definition = config.path("taskDefinitionArn").asText("");
        check(definition.matches(ecs + "task-definition/[A-Za-z0-9_-]{1,255}:[1-9][0-9]{0,9}"));
        String queue = config.path("eventQueueArn").textValue();
        if (config.has("eventQueueArn")) {
            check(queue != null);
            SqsEventPoller.validateQueue(target, queue);
        }
        return new EcsTarget(cluster, prefix, definition,
                strings(config, "requiredContainers", "[A-Za-z0-9_-]{1,255}", 10),
                strings(config, "passRoleArns", arn + "iam::" + target.accountId() + ":role/[A-Za-z0-9_+=,.@/-]{1,128}", 2),
                strings(config, "subnets", "subnet-([a-f0-9]{8}|[a-f0-9]{17})", 16),
                strings(config, "securityGroups", "sg-([a-f0-9]{8}|[a-f0-9]{17})", 5), queue);
    }

    boolean matches(String task) {
        return task != null && task.matches(Pattern.quote(taskPrefix) + "[a-f0-9]{32}");
    }

    private static List<String> strings(JsonNode config, String key, String pattern, int limit) {
        JsonNode values = config.path(key);
        check(values.isArray() && !values.isEmpty() && values.size() <= limit);
        var result = new ArrayList<String>();
        for (var value : values) {
            check(value.isTextual() && value.textValue().matches(pattern) && !result.contains(value.textValue()));
            result.add(value.textValue());
        }
        return List.copyOf(result);
    }

    static void check(boolean valid) {
        if (!valid) throw new IllegalArgumentException("INVALID_ECS_BINDING");
    }
}

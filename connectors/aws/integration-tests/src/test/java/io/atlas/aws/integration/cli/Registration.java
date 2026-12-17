package io.atlas.aws.integration.cli;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.atlas.platform.contracts.AuthorizedTarget;
import io.atlas.platform.contracts.ExecutionCommand;
import io.atlas.platform.contracts.WorkerRoute;

import java.io.IOException;
import java.io.PrintStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import static io.atlas.aws.integration.cli.AtlasCli.*;

/** Test-only registration. Only Trigger is sent to the local ingress topic. */
record Registration(ObjectNode document, WorkerRoute route, Job job, AuthorizedTarget target) {
    private static final int MAX_BYTES = 1_048_576;
    private static final String ROLE = "role/[A-Za-z0-9_+=,.@/-]{1,128}";
    private static final String BATCH_NAME = "[A-Za-z0-9_][A-Za-z0-9_-]{0,127}";

    record Key(String tenantId, String applicationId, String nodeId, int jobDefinitionVersion,
               String jobType, String targetRef, int targetVersion) {}

    record Trigger(int schemaVersion, String eventType, String eventId, String jobRunId, Key registration) {
        String key() { return registration.tenantId() + ":" + jobRunId; }
    }

    Key key() {
        return new Key(document.get("tenantId").textValue(), document.get("applicationId").textValue(),
                job.node(), job.version(), route.jobType(), document.get("targetRef").textValue(),
                document.get("targetVersion").intValue());
    }

    Trigger trigger() {
        return new Trigger(1, "TEST_JOB_REQUESTED", UUID.randomUUID().toString(), UUID.randomUUID().toString(), key());
    }

    static Registration read(Path file) throws IOException {
        if (!Files.isRegularFile(file)) throw new IOException("Registration file not found. Supply a regular JSON file.");
        try (var input = Files.newInputStream(file)) {
            return parse(input.readNBytes(MAX_BYTES + 1));
        }
    }

    static Registration parse(byte[] bytes) throws IOException {
        if (bytes.length > MAX_BYTES) throw new IOException("Registration exceeds 1 MiB");
        JsonNode node;
        try {
            node = JSON.readTree(bytes);
        } catch (JsonProcessingException invalid) {
            var loc = invalid.getLocation();
            throw new IOException("Invalid JSON. Check syntax, duplicate fields and trailing content"
                    + (loc == null ? "" : " at line " + loc.getLineNr() + ", column " + loc.getColumnNr()));
        }
        var root = new Fields(node, "");
        root.only("schemaVersion", "jobType", "tenantId", "applicationId", "nodeId", "jobDefinitionVersion",
                "effectivePriority", "submissionDeadlineSeconds", "targetRef", "targetVersion", "parameterSchemaRef",
                "observationPolicyRef", "exitCriteriaRef", "parameters", "simulationScenario", "aws");
        root.integer("schemaVersion", 1);
        String type = root.id("jobType");
        var route = WORKERS.stream().map(AtlasCli::route).filter(r -> r.jobType().equals(type)).findFirst()
                .orElseThrow(() -> new IllegalArgumentException("Unsupported jobType. Use a jobType from the examples."));
        var job = new Job(root.id("nodeId"), root.integer("jobDefinitionVersion", 1_000_000),
                root.id("effectivePriority"), root.integer("submissionDeadlineSeconds", 86400));
        String tenant = root.id("tenantId");
        String app = root.id("applicationId");
        String ref = root.id("targetRef");
        int version = root.integer("targetVersion", 1_000_000);
        root.id("parameterSchemaRef");
        root.id("observationPolicyRef");
        root.id("exitCriteriaRef");
        if (node.has("simulationScenario") && !SCENARIOS.contains(root.id("simulationScenario"))) {
            throw new IllegalArgumentException("simulationScenario must be one of " + SCENARIOS);
        }
        var params = root.child("parameters");
        if (route.workerId().startsWith("aws-lambda-")) {
            params.only("businessDate", "dryRun");
            String date = params.text("businessDate", "[0-9]{4}-[0-9]{2}-[0-9]{2}");
            try {
                LocalDate.parse(date);
            } catch (java.time.DateTimeException invalid) {
                throw new IllegalArgumentException("parameters.businessDate must be a real date in YYYY-MM-DD format");
            }
            if (params.node.has("dryRun") && !params.node.get("dryRun").isBoolean()) {
                throw new IllegalArgumentException("parameters.dryRun must be true or false");
            }
        } else {
            params.only();
        }
        if ("aws-glue".equals(route.workerId())) {
            if (node.has("aws")) throw new IllegalArgumentException("Glue is simulator only. Omit aws.");
            return new Registration((ObjectNode) node, route, job, null);
        }

        var aws = root.child("aws");
        aws.only("credentialRef", "accountId", "region", "sourceRoleArn", "sourceUserArn", "roleArn", "externalIdRef",
                "resourceArn", "configuration");
        aws.id("credentialRef");
        String account = aws.text("accountId", "[0-9]{12}");
        String region = aws.text("region", "[a-z]{2}(-[a-z0-9]+)+-[0-9]+");
        String partition = region.startsWith("cn-") ? "aws-cn" : region.startsWith("us-gov-") ? "aws-us-gov" : "aws";
        String arn = "arn:" + partition + ":";
        String iam = arn + "iam::" + account + ":";
        if (aws.node.has("sourceRoleArn") == aws.node.has("sourceUserArn")) {
            throw new IllegalArgumentException("Specify exactly one of aws.sourceRoleArn or aws.sourceUserArn");
        }
        if (aws.node.has("sourceUserArn")) {
            aws.text("sourceUserArn", arn + "iam::[0-9]{12}:user/(?:[A-Za-z0-9_+=,.@/-]{1,510}/)?[A-Za-z0-9_+=,.@-]{1,64}");
        } else {
            aws.text("sourceRoleArn", arn + "iam::[0-9]{12}:" + ROLE);
        }
        String role = aws.text("roleArn", iam + ROLE);
        String external = aws.node.hasNonNull("externalIdRef")
                ? aws.text("externalIdRef", "[A-Z][A-Z0-9_]{0,127}") : null;
        String scope = ":" + region + ":" + account + ":";
        var cfg = aws.child("configuration");
        String resource;
        switch (route.workerId()) {
            case "aws-batch" -> {
                String prefix = arn + "batch" + scope;
                resource = aws.text("resourceArn", prefix + "job-queue/" + BATCH_NAME);
                cfg.only("jobDefinitionArn", "computeEnvironmentArn", "eventQueueArn");
                cfg.text("jobDefinitionArn", prefix + "job-definition/" + BATCH_NAME + ":[1-9][0-9]{0,8}");
                cfg.text("computeEnvironmentArn", prefix + "compute-environment/" + BATCH_NAME);
            }
            case "aws-ec2-ssm" -> {
                resource = aws.text("resourceArn", arn + "ec2" + scope + "instance/i-([0-9a-f]{8}|[0-9a-f]{17})");
                cfg.only("documentName", "documentVersion", "pluginName", "template", "eventQueueArn");
                cfg.text("documentName", "AWS-RunShellScript");
                cfg.text("documentVersion", "1");
                cfg.text("pluginName", "aws:runShellScript");
                cfg.text("template", "sleep-15");
            }
            case "aws-ecs" -> {
                String prefix = arn + "ecs" + scope;
                resource = aws.text("resourceArn", prefix + "cluster/[A-Za-z0-9_-]{1,255}");
                if (resource.replace(":cluster/", ":task/").length() + 33 > 256) {
                    throw new IllegalArgumentException("aws.resourceArn cluster name too long for a scoped task ID");
                }
                cfg.only("taskDefinitionArn", "requiredContainers", "passRoleArns", "subnets", "securityGroups", "eventQueueArn");
                cfg.text("taskDefinitionArn", prefix + "task-definition/[A-Za-z0-9_-]{1,255}:[1-9][0-9]{0,9}");
                cfg.list("requiredContainers", "[A-Za-z0-9_-]{1,255}", 1, 10);
                cfg.list("passRoleArns", iam + ROLE, 1, 2);
                cfg.list("subnets", "subnet-([a-f0-9]{8}|[a-f0-9]{17})", 1, 16);
                cfg.list("securityGroups", "sg-([a-f0-9]{8}|[a-f0-9]{17})", 1, 5);
            }
            case "aws-lambda-sync", "aws-lambda-async" -> {
                resource = aws.text("resourceArn", arn + "lambda" + scope + "function:[A-Za-z0-9_-]{1,64}:[1-9][0-9]{0,17}");
                cfg.only("invokeTimeoutSeconds", "evidenceTimeoutSeconds", "resultFields", "eventQueueArn");
                cfg.integer("invokeTimeoutSeconds", 30);
                cfg.integer("evidenceTimeoutSeconds", 604800);
                cfg.list("resultFields", "[A-Za-z][A-Za-z0-9_]{0,30}", 0, 8);
            }
            default -> throw new IllegalArgumentException("No registration contract for this worker");
        }
        if (cfg.node.has("eventQueueArn") || !Set.of("aws-lambda-sync", "aws-ecs").contains(route.workerId())) {
            cfg.text("eventQueueArn", arn + "sqs" + scope + "[A-Za-z0-9_-]{1,80}");
        }
        var target = new AuthorizedTarget(tenant, Set.of(app), ref, version, route.workerId(), route.routeVersion(),
                type, partition, account, region, resource, role, external, cfg.node);
        return new Registration((ObjectNode) node, route, job, target);
    }

    private void checkTrigger(Trigger event, PrintStream out) {
        if (event.schemaVersion() != 1 || !"TEST_JOB_REQUESTED".equals(event.eventType())
                || !key().equals(event.registration())) {
            throw new IllegalArgumentException("Registration does not match the consumed trigger");
        }
        out.printf("Resolved %s / %s / %s v%d -> %s v%d (%s).%n", key().tenantId(), key().applicationId(),
                job.node(), job.version(), key().targetRef(), key().targetVersion(), route.workerId());
    }

    ExecutionCommand nativeRequest(Trigger event, PrintStream out) {
        checkTrigger(event, out);
        var command = job.command(route, key().tenantId(), key().applicationId(), key().targetRef(),
                key().targetVersion(), document.get("parameters"), event.jobRunId(), event.eventId());
        if (target == null || !target.authorizes(command)) throw new IllegalArgumentException("No authorized native target");
        return command;
    }

    String sourceArn() {
        var aws = document.get("aws");
        return aws.get(aws.has("sourceUserArn") ? "sourceUserArn" : "sourceRoleArn").textValue();
    }

    String scenario() {
        return document.path("simulationScenario").asText("succeed");
    }

    ExecutionCommand resolve(Trigger event, PrintStream out) {
        checkTrigger(event, out);
        out.println("Compose simulator uses local / mock-atlas / simulator v1. AWS settings stay in the registration.");
        return job.command(route, "local", "mock-atlas", "simulator", 1,
                JSON.createObjectNode().put("scenario", scenario()),
                event.jobRunId(), event.eventId());
    }

    void preview(PrintStream out) throws IOException {
        if (target == null) {
            out.println("Valid Glue simulator registration. No native Glue adapter or IAM policy is available.");
            return;
        }
        var command = job.command(route, key().tenantId(), key().applicationId(), key().targetRef(),
                key().targetVersion(), document.get("parameters"), UUID.randomUUID().toString(), null);
        if (!target.authorizes(command)) throw new IllegalStateException("Target mismatch");
        var snapshot = JSON.createObjectNode().put("connectorType", "AWS").put("integrationStrategy", "NATIVE_API")
                .put("credentialRef", document.at("/aws/credentialRef").textValue());
        for (String name : Set.of("schemaVersion", "jobType", "tenantId", "applicationId", "targetRef", "targetVersion",
                "parameterSchemaRef", "observationPolicyRef", "exitCriteriaRef")) {
            snapshot.set(name, document.get(name));
        }
        snapshot.set("route", JSON.valueToTree(command.route()));
        var config = (ObjectNode) target.configuration();
        snapshot.set("nativeConfig", config.put(route.workerId().startsWith("aws-lambda-") ? "functionArn" : "resourceArn",
                target.resourceArn()));
        IamDraft.print(target, sourceArn(), out);
        out.println("Operator registry draft, kept off Kafka\n" + pretty(Map.of("schemaVersion", 1, "targets", java.util.List.of(target))));
        out.println("Atlas registration snapshot draft, references require owner approval\n" + pretty(snapshot));
        out.println("Native command preview only, never published\n" + pretty(command));
        out.println("No changes to IAM, Atlas or AWS. Verify policies and access in a sandbox.");
    }

    /** Reject unknown properties even though the shared wire mapper tolerates extensions. */
    private record Fields(JsonNode node, String prefix) {
        Fields {
            if (node == null || !node.isObject()) throw new IllegalArgumentException(
                    (prefix.isEmpty() ? "Registration" : prefix.substring(0, prefix.length() - 1)) + " must be a JSON object");
        }

        Fields child(String name) { return new Fields(node.get(name), prefix + name + "."); }

        void only(String... names) {
            var allowed = Set.of(names);
            if (node.properties().stream().anyMatch(field -> !allowed.contains(field.getKey()))) {
                throw new IllegalArgumentException("Unexpected field in " + (prefix.isEmpty() ? "registration" : prefix.substring(0, prefix.length() - 1))
                        + ". Use only the template fields. Do not include secrets.");
            }
        }

        String id(String name) { return text(name, NAME); }

        String text(String name, String regex) {
            JsonNode value = node.path(name);
            if (!value.isTextual() || !value.textValue().matches(regex)) {
                throw new IllegalArgumentException(prefix + name + " is missing or invalid. Expected " + regex);
            }
            return value.textValue();
        }

        int integer(String name, int max) {
            JsonNode value = node.path(name);
            if (!value.isIntegralNumber() || !value.canConvertToInt() || value.intValue() < 1 || value.intValue() > max) {
                throw new IllegalArgumentException(prefix + name + " must be an integer between 1 and " + max);
            }
            return value.intValue();
        }

        void list(String name, String pattern, int min, int max) {
            JsonNode values = node.path(name);
            if (!values.isArray() || values.size() < min || values.size() > max) {
                throw new IllegalArgumentException(prefix + name + " must be an array with " + min + " to " + max + " items");
            }
            var distinct = new HashSet<String>();
            for (var v : values) {
                if (!v.isTextual() || !v.textValue().matches(pattern) || !distinct.add(v.textValue())) {
                    throw new IllegalArgumentException(prefix + name + " requires distinct values matching " + pattern);
                }
            }
        }
    }
}

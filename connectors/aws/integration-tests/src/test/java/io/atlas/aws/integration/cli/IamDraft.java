package io.atlas.aws.integration.cli;

import com.fasterxml.jackson.databind.node.ObjectNode;
import io.atlas.platform.contracts.AuthorizedTarget;

import java.io.IOException;
import java.io.PrintStream;
import java.util.List;
import java.util.Map;

import static io.atlas.aws.integration.cli.AtlasCli.*;

/** Prints review material only. Never resolves the external ID or calls IAM. */
final class IamDraft {
    static void print(AuthorizedTarget target, String sourceArn, PrintStream out) throws IOException {
        String role = target.roleArn();
        String region = target.region();
        String resource = target.resourceArn();
        String arn = "arn:" + target.partition() + ":";
        var config = target.configuration();
        var grants = JSON.createArrayNode();
        switch (target.workerId()) {
            case "aws-batch" -> {
                String jobs = arn + "batch:" + region + ":" + target.accountId() + ":job/*";
                grants.add(allow(List.of("batch:SubmitJob"), List.of(resource, config.get("jobDefinitionArn").textValue(), jobs)));
                grants.add(regional(region, "batch:DescribeJobQueues", "batch:DescribeComputeEnvironments", "batch:DescribeJobs"));
                grants.add(allow(List.of("batch:CancelJob", "batch:TerminateJob"), jobs));
            }
            case "aws-ec2-ssm" -> {
                grants.add(allow(List.of("ssm:SendCommand"), List.of(resource, arn + "ssm:" + region + "::document/AWS-RunShellScript")));
                grants.add(regional(region, "ssm:GetCommandInvocation", "ssm:CancelCommand"));
                out.println("AWS-RunShellScript grants broader access than the adapter's fixed sleep-15 template. Isolate the sandbox node.");
            }
            case "aws-ecs" -> {
                var cluster = Map.of("ArnEquals", Map.of("ecs:cluster", resource));
                grants.add(allow(List.of("ecs:RunTask"), config.get("taskDefinitionArn")).set("Condition", JSON.valueToTree(cluster)));
                grants.add(allow(List.of("ecs:ListTasks"), "*").set("Condition", JSON.valueToTree(cluster)));
                grants.add(allow(List.of("ecs:DescribeTasks", "ecs:StopTask"), resource.replace(":cluster/", ":task/") + "/*"));
                grants.add(allow(List.of("iam:PassRole"), config.get("passRoleArns")).set("Condition", JSON.valueToTree(
                        Map.of("StringEquals", Map.of("iam:PassedToService", "ecs-tasks.amazonaws.com")))));
            }
            case "aws-lambda-sync", "aws-lambda-async" -> grants.add(allow(List.of("lambda:InvokeFunction"), resource));
            default -> throw new IllegalArgumentException("No IAM draft for this worker");
        }
        if (config.has("eventQueueArn")) {
            grants.add(allow(List.of("sqs:ReceiveMessage", "sqs:DeleteMessage"), config.get("eventQueueArn")));
            out.println("Restrict sqs:SendMessage to the approved source. Use one queue per target.");
        }
        var trust = JSON.createObjectNode().put("Effect", "Allow").put("Action", "sts:AssumeRole");
        trust.putObject("Principal").put("AWS", sourceArn);
        if (target.externalIdRef() != null) {
            trust.putObject("Condition").putObject("StringEquals").put("sts:ExternalId",
                    "<replace securely with value referenced by " + target.externalIdRef() + ">");
        }
        out.println("Target trust draft (merge the statement with existing trust and resolve any external ID securely)\n" + policy(List.of(trust)));
        out.println("Source identity permissions in caller account\n" + policy(List.of(allow(List.of("sts:AssumeRole"), role))));
        out.println("Target role permissions for review, including supported controls\n" + policy(grants));
    }

    private static ObjectNode regional(String region, String... actions) {
        return allow(List.of(actions), "*").set("Condition", JSON.valueToTree(
                Map.of("StringEquals", Map.of("aws:RequestedRegion", region))));
    }

    private static ObjectNode allow(List<String> actions, Object resource) {
        return JSON.valueToTree(Map.of("Effect", "Allow", "Action", actions, "Resource", resource));
    }

    private static String policy(Object statements) throws IOException {
        return pretty(Map.of("Version", "2012-10-17", "Statement", statements));
    }
}

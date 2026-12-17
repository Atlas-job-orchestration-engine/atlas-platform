package io.atlas.aws.integration.cli;

import java.io.File;
import java.io.PrintStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import software.amazon.awssdk.auth.credentials.AwsCredentials;
import software.amazon.awssdk.auth.credentials.AwsSessionCredentials;
import software.amazon.awssdk.auth.credentials.ProcessCredentialsProvider;
import software.amazon.awssdk.core.exception.SdkException;
import software.amazon.awssdk.profiles.ProfileFile;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.sts.StsClient;
import software.amazon.awssdk.services.sts.model.GetCallerIdentityResponse;
import software.amazon.awssdk.services.sts.model.StsException;

import static io.atlas.aws.integration.cli.AtlasCli.JSON;

/** One explicit profile, one validated file, one short-lived worker JVM. */
final class AwsRun {
    private static final String PROFILE = "[A-Za-z0-9_][A-Za-z0-9_.-]{0,127}";

    /** Explicit inventory only. Never change the selected profile or try a workload API. */
    static void findProfiles(Registration registration, PrintStream out) {
        if (registration.target() == null) throw new IllegalArgumentException("Glue has no registered AWS role.");
        findProfiles(registration.sourceArn(), out,
                ProfileFile.defaultProfileFile().profiles().keySet().stream().sorted().toList(), profile -> {
                    try (var provider = profileProvider(profile);
                         var client = sts(registration.target().region(), provider.resolveCredentials())) {
                        return client.getCallerIdentity();
                    }
                });
    }

    static void findProfiles(String source, PrintStream out, Iterable<String> profiles,
                             java.util.function.Function<String, GetCallerIdentityResponse> lookup) {
        String account = source.split(":", 6)[4];
        out.println("Checking configured profiles for the source account " + account);
        boolean found = false;
        for (String profile : profiles) {
            if (!profile.matches(PROFILE)) {
                out.println("Skipped a profile with an unsupported name.");
                continue;
            }
            try {
                var identity = lookup.apply(profile);
                boolean sameAccount = account.equals(identity.account());
                boolean user = source.contains(":user/");
                boolean match = sameAccount && (!user || source.equals(identity.arn()));
                String status = !sameAccount ? "different account"
                        : !match ? "different principal" : user ? "registered IAM user"
                        : matchesSource(source, identity.arn()) ? "already using source role" : "account match, role access unverified";
                out.printf("%s | %s | %s%n", profile, identity.account(), status);
                if (match) {
                    found = true;
                    out.println("export AWS_PROFILE=" + profile);
                }
            } catch (SdkException failed) {
                out.println(profile + " | could not verify identity. Check login and regional STS connectivity.");
            }
        }
        if (!found) throw new IllegalStateException("No verified profile in " + account
                + ". Check profile login or confirm approved cross-account access.");
        out.println("Run --aws-check with the selected profile to verify role access. No profile was changed.");
    }

    private static ProcessCredentialsProvider profileProvider(String profile) {
        return ProcessCredentialsProvider.builder()
                .command(java.util.List.of("aws", "configure", "export-credentials", "--format", "process", "--profile", profile)).build();
    }

    static void start(Registration registration, String mode, PrintStream out) throws Exception {
        var target = registration.target();
        if (target == null) throw new IllegalArgumentException("Glue has no native adapter. No AWS calls made.");
        String profile = System.getenv("AWS_PROFILE");
        if (profile == null || !profile.matches(PROFILE) || !ProfileFile.defaultProfileFile().profiles().containsKey(profile)) {
            throw new IllegalArgumentException("Choose a configured AWS_PROFILE. Run --aws-profiles with the same file to find account matches.");
        }
        String external = target.externalIdRef();
        if (external != null && (!external.startsWith("ATLAS_") || System.getenv(external) == null
                || System.getenv(external).isBlank())) {
            throw new IllegalArgumentException("Use an ATLAS_ external ID reference and set its value securely in the environment.");
        }
        out.printf("Profile %s | %s | %s | %s%n", profile, target.workerId(), target.region(), target.resourceArn());
        if (target.configuration().has("taskDefinitionArn")) {
            out.println("Fargate | count 1 | private networking | " + target.configuration().get("taskDefinitionArn").asText());
        }
        var credentials = sourceCredentials(registration, profile, mode.equals("--aws-check"), out);
        if (mode.equals("--aws-check")) return;

        String cp = classpath(target.workerId());
        var process = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-Duser.timezone=UTC", "-Daws.ignoreConfiguredEndpointUrls=true",
                "-Dlogback.configurationFile=" + System.getProperty("logback.configurationFile"),
                "-cp", cp, NativeJob.class.getName(), mode).redirectOutput(ProcessBuilder.Redirect.INHERIT)
                .redirectError(ProcessBuilder.Redirect.INHERIT);
        // Pass only source session credentials to the SDK. The adapter assumes the target
        // with its own least-privilege session policy. No credentials in argv, JSON or Kafka.
        var env = process.environment();
        env.keySet().removeIf(name -> name.startsWith("AWS_"));
        env.put("AWS_ACCESS_KEY_ID", credentials.accessKeyId());
        env.put("AWS_SECRET_ACCESS_KEY", credentials.secretAccessKey());
        env.put("AWS_SESSION_TOKEN", credentials.sessionToken());
        env.put("AWS_EC2_METADATA_DISABLED", "true");
        var worker = process.start();
        try (var stream = worker.getOutputStream()) {
            JSON.writeValue(stream, registration.document());
        }
        if (worker.waitFor() != 0) throw new IllegalStateException("Native test did not complete successfully. Check the original attempt before retrying.");
    }

    static boolean matchesSource(String sourceRole, String caller) {
        String prefix = sourceRole.substring(0, sourceRole.indexOf(":role/")).replace(":iam:", ":sts:")
                + ":assumed-role/" + sourceRole.substring(sourceRole.lastIndexOf('/') + 1) + "/";
        return caller.startsWith(prefix) && caller.length() > prefix.length();
    }

    static void showChain(PrintStream out, String caller, String source, String target) {
        String callerAccount = caller.split(":", 6)[4];
        String sourceAccount = source.split(":", 6)[4];
        if (source.contains(":user/")) {
            out.printf("STS caller %s%nRegistered local IAM user %s%nDirect target role %s%n", caller, source, target);
            return;
        }
        out.printf("STS caller %s%nSource role %s%nTarget role %s%n", caller, source, target);
        if (!callerAccount.equals(sourceAccount)) {
            out.printf("Cross-account first step (%s -> %s). Confirm this is intended before changing IAM.%n",
                    callerAccount, sourceAccount);
            out.printf("GetRole with this profile searches %s. To inspect the source role, use a profile in %s.%n",
                    callerAccount, sourceAccount);
        }
    }

    static void explainDenial(PrintStream out, String from, String role, boolean first) {
        String account = role.split(":", 6)[4];
        out.printf("Denied step: %s -> %s%n", from, role);
        if (first) out.println("Target role and workload permissions have not been tested.");
        out.printf("The role owner can inspect trust using an authorized AWS_PROFILE in %s with%n", account);
        out.printf("aws iam get-role --profile \"$AWS_PROFILE\" --role-name %s "
                        + "--query '{Arn:Role.Arn,Trust:Role.AssumeRolePolicyDocument.Statement[].{Effect:Effect,Principal:Principal,Action:Action}}' --output json%n",
                role.substring(role.lastIndexOf('/') + 1));
        out.println("Check the caller's sts:AssumeRole permission on that ARN, the role's trusted principals, conditions and explicit denies.");
        if (from.contains(":assumed-role/")) out.println("Check the underlying IAM role or SSO permission set for the caller.");
        if (first) out.println("If the source role is ECS-only, use an approved sandbox source role. Preserve the ECS service trust.");
        if (!first && from.contains(":user/")) {
            out.println("Local user mode requires the team target role to trust the exact registered IAM user. No team profile is needed locally.");
        }
    }

    private static StsClient sts(String region, AwsCredentials credentials) {
        return StsClient.builder().region(Region.of(region)).credentialsProvider(() -> credentials)
                .overrideConfiguration(config -> config.apiCallTimeout(Duration.ofSeconds(15))
                        .apiCallAttemptTimeout(Duration.ofSeconds(5))).build();
    }

    private static AwsSessionCredentials sourceCredentials(Registration registration, String profile,
                                                            boolean check, PrintStream out) {
        var target = registration.target();
        String source = registration.sourceArn();
        String stage = "AWS CLI v2 profile export";
        try (var provider = profileProvider(profile)) {
            var initial = provider.resolveCredentials();
            stage = "STS GetCallerIdentity";
            AwsSessionCredentials worker;
            try (var client = sts(target.region(), initial)) {
                var caller = client.getCallerIdentity().arn();
                showChain(out, caller, source, target.roleArn());
                if (source.contains(":user/")) {
                    stage = "STS GetSessionToken for the registered local IAM user";
                    worker = localSession(source, caller, initial, client);
                } else if (matchesSource(source, caller) && initial instanceof AwsSessionCredentials session) {
                    worker = session;
                } else {
                    stage = "STS AssumeRole into aws.sourceRoleArn";
                    try {
                        var result = client.assumeRole(r -> r.roleArn(source).roleSessionName("atlas-cli-source")
                                .durationSeconds(3600)).credentials();
                        worker = AwsSessionCredentials.create(result.accessKeyId(), result.secretAccessKey(), result.sessionToken());
                    } catch (StsException e) {
                        if (accessDenied(e)) explainDenial(out, caller, source, true);
                        throw e;
                    }
                }
            }
            out.println("Source session available. The adapter uses the registered target role.");
            if (check) {
                stage = "STS AssumeRole into aws.roleArn";
                try (var client = sts(target.region(), worker)) {
                    client.assumeRole(r -> r.roleArn(target.roleArn()).roleSessionName("atlas-cli-check")
                            .durationSeconds(900).externalId(target.externalIdRef() == null ? null : System.getenv(target.externalIdRef()))
                            .policy("""
                                    {"Version":"2012-10-17","Statement":[{"Effect":"Deny","Action":"*","Resource":"*"}]}
                                    """));
                } catch (StsException e) {
                    if (accessDenied(e)) explainDenial(out, source, target.roleArn(), false);
                    throw e;
                }
                out.println("STS role chain verified. Resource access and networking remain untested. No job submitted.");
            }
            return worker;
        } catch (StsException e) {
            String code = e.awsErrorDetails() == null ? null : e.awsErrorDetails().errorCode();
            String detail = code != null && code.matches("[A-Za-z0-9_.-]{1,80}") ? " " + code : "";
            String requestId = e.requestId();
            String reference = requestId != null && requestId.matches("[A-Za-z0-9-]{1,128}")
                    ? " AWS request ID " + requestId + "." : "";
            throw new IllegalStateException(stage + " failed (" + e.statusCode() + detail + ")."
                    + reference + " No job submitted.");
        } catch (SdkException e) {
            throw new IllegalStateException(stage + " failed. Check AWS CLI login, credentials and regional STS connectivity. No job submitted.");
        }
    }

    /** Local test only. Never fall back to an IAM user after a registered role fails. */
    static AwsSessionCredentials localSession(String user, String caller, AwsCredentials credentials, StsClient sts) {
        if (!user.contains(":user/") || !user.equals(caller)) {
            throw new IllegalArgumentException("AWS_PROFILE does not match aws.sourceUserArn. No job submitted.");
        }
        if (credentials instanceof AwsSessionCredentials session) return session;
        // Keep long-lived profile keys out of the worker JVM. Only AssumeRole reaches the target account.
        var temporary = sts.getSessionToken(r -> r.durationSeconds(1800)).credentials();
        return AwsSessionCredentials.create(temporary.accessKeyId(), temporary.secretAccessKey(), temporary.sessionToken());
    }

    private static boolean accessDenied(StsException failure) {
        return failure.awsErrorDetails() != null && ("AccessDenied".equals(failure.awsErrorDetails().errorCode())
                || "AccessDeniedException".equals(failure.awsErrorDetails().errorCode()));
    }

    static String classpath(String id) throws Exception {
        String cp = System.getProperty("java.class.path");
        if (id.equals("aws-lambda-sync") || id.equals("aws-lambda-async")) return cp;
        if (!java.util.Set.of("aws-ecs", "aws-batch", "aws-ec2-ssm").contains(id)) {
            throw new IllegalArgumentException("No native adapter for " + id);
        }
        // Build only the selected SDK and worker. Keep optional dependencies out of offline tests.
        var build = new ProcessBuilder("mvn", "-q", "-B", "-ntp", "-pl", ":atlas-" + id, "-am",
                "compile", "dependency:build-classpath", "-DexcludeArtifactIds=commons-logging",
                "-Dmdep.outputFile=target/atlas-native.cp",
                "-Dmdep.regenerateFile=true").inheritIO().start();
        if (build.waitFor() != 0) throw new IllegalStateException("Could not build " + id + ". No job submitted.");
        var dir = Path.of("connectors/aws/workers", id.substring(4), "target");
        return cp + File.pathSeparator + dir.resolve("classes") + File.pathSeparator
                + Files.readString(dir.resolve("atlas-native.cp")).strip();
    }
}

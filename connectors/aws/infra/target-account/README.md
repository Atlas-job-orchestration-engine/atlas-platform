# Target-account role

Run this composition using the approved target account. Create one scoped role for a registered target trust boundary. Set `source_worker_role_arn` to the specific host worker IAM role and supply a service- and target-specific policy using the application owner's approved actions, resources and conditions. An optional external ID can be used with the corresponding registered binding.

Record the target role and region in the Atlas registry. Grant the host role `sts:AssumeRole` access to the exact target role. Validate both allowed and denied actions with short-lived credentials and attach the sanitized evidence to the integration row.

# AWS-10 and AWS-14 · Single-node SSM sandbox record

Member 3 · 2026-12-15 · ap-southeast-2 · worker 0.1.0-SNAPSHOT · AWS route v1 · target v1 · shared checkout 6cc53f5. STS confirmed the authorized default CLI caller. IDs are shown as prefixes only. The target was one approved EC2 managed node using AWS-RunShellScript version 1 and plugin aws:runShellScript. [Run instructions](README.md).

## Live notifications on 2026-12-15

The [Kafka round trip](../../integration-tests/member-3.md#live-eventbridge-verification) passed on the integration checkout. The native worker assumed AtlasSSMWorkerRole and submitted a single command (`17d0facf`). Kafka received SUBMITTING, SUBMITTED, RUNNING and SUCCEEDED. Invocation notifications `3f1cd68d` and `7aa1506d` supplied the last two observations via the encrypted queue. The terminal notification triggered a GetCommandInvocation check for the registered node, document version 1 and plugin response code 0. The test matched the terminal event ID to the processed PostgreSQL inbox entry for the configured queue and verified that the stored scoped identity matched the submission receipt and terminal Kafka observation.

The earlier direct tests below document the original baseline. This notification run covered successful completion only. Cancellation and timeout delivery through EventBridge still need separate live tests.

## Earlier native checks

| Case | Attempt / command prefixes | Invocation evidence | Result |
| --- | --- | --- | --- |
| Supplied invocation | Prior test / cf97136b | GetCommandInvocation confirmed Success, code 0, 120009 ms | Pass |
| Completion | fe1623c4 / a2ebec7b | SendCommand receipt, InProgress, Success, plugin response 0, 15008 ms | Pass |
| Cancellation | d457d4b5 / f59c2545 | InProgress, singleton CancelCommand, Cancelled, response 137, 2907 ms | Pass |
| Lost response | 716f7b6b / faaa33e2 | One real SendCommand. Injected loss before the adapter saw the response. UNCERTAIN with no identity. Reconciliation and control held. Separate observer verified Success, code 0, 15004 ms | Pass for safe hold |
| IAM status read | a2ebec7b | GetCommandInvocation allowed and denied on the same invocation under two restricted STS sessions | Pass |
| Send scope | IAM policy simulation | Registered document and node allowed, synthetic unregistered document and node implicitly denied | Simulation only |
| Delayed visibility | Fake client | InvocationDoesNotExist within grace interval, unavailable after timeout, then InProgress on recovery | Pass locally |

The three adapter submissions used the built-in 15-second sleep. All had terminal evidence at final inspection. No user-supplied commands, output or error streams were retained. The SSM agent was already present. No node configuration was changed.

The worker build, fake-client tests and native Spring profile replay test passed. Real local Kafka and PostgreSQL produced one SUBMITTING, SUBMITTED, SUCCEEDED sequence and one persisted identity across repeated delivery with a fake SDK client. The local image ID was `sha256:34ce6cc30aea67dc7f9baf9337a54089ae1b11f3ee6c9c682e7a3646c7b5fbc1`.

Live tests used the adapter directly with the approved profile. Deployment-role enforcement including denied SendCommand, automatic recovery without an ID, business templates, coordinator approval, production capacity and rollback acceptance remain outside this proof. Keep admission disabled.

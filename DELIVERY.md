# Atlas release workflow

The [platform](https://github.com/Atlas-job-orchestration-engine/atlas-platform) contains the entire working source. The [AWS connector](https://github.com/Atlas-job-orchestration-engine/atlas-connector-aws) has an independent Git index at `connectors/aws`. Platform clones work without credentials for the connector. In a fresh clone, run `./tools/atlas attach` once before editing AWS code. It fetches history and attaches the recorded revision without overwriting files. This checkout is already attached.

## Make a change

Run `./tools/atlas status` to see both working trees. The AWS files appear in both. They are the same files on disk. Save edits before switching branches, pulling or restoring in either repository. A parent checkout can change files in the nested checkout.

For platform changes outside connectors/aws, stage specific files at the root, commit and push normally. For AWS changes on main, run from the platform root:

```sh
git -C connectors/aws add services/connector/main.py
git -C connectors/aws commit -m "Update AWS command routing"
./tools/atlas push
```

Replace the example path with the files you edited. The helper requires both branches to be main and the connector changes committed. It pushes the connector, compares the full staged subtree to its Git tree, records the revision, commits the snapshot and pushes the platform. If the second push fails, the first can already have deployed. Integrate platform changes before retrying. There are no force pushes. Use `git -C connectors/aws push origin main` to deploy just the connector. Run the helper later to update the platform.

For pull requests, work on a connector branch and push it from the connector directory. After merge, switch the connector back to main and fast-forward it before using the helper. The helper publishes main directly. For platform review, stage the connector snapshot on a platform branch with `git -C connectors/aws log -1 --format='%H %T' > .aws-connector-revision` followed by `git add .aws-connector-revision connectors/aws`. Push that branch and open a platform pull request.

## What runs

The platform verifies the integrated Java build and the pinned connector tree. The connector owns [AWS releases](https://github.com/Atlas-job-orchestration-engine/atlas-connector-aws/actions/workflows/delivery.yml). A platform-only push cannot overwrite a newer connector deployment. Shared Java modules are pinned separately under connectors/aws/build-support for standalone builds. Refresh those copies when changing the shared Java contract.

The [operator guide](connectors/aws/services/README.md) covers the Kafka, DynamoDB, EventBridge, ECS and CloudFront pilot, web access and rollback. The workload role is limited to the connector main branch. Restrict who can push there and review changes to deployment scripts. Other connectors do not yet have deployment targets in this account.

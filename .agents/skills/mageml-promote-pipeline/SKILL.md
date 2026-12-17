---
name: mageml-promote-pipeline
description: Moves pipelines from dev to staging to prod with promotions that are reviewed, approved and rolled back. Use when setting up environments, promoting a pipeline, deciding a promotion, or copying pipelines between projects.
---

# Promote pipelines between environments

A promotion takes a pipeline from one project to another (dev to staging, staging to
prod). The receiving project shows what would change, file by file, and writes nothing
until someone approves it there; an applied promotion rolls back. Guide:
[promotions](https://github.com/jospablo777/mage-ml/blob/main/docs-md/guides/pipelines/promotions.md).

## Use another skill when

| The task | Skill |
| --- | --- |
| Branches, pull requests and servers that sync from Git | `mageml-version-control` |
| Checks before a promotion is proposed | `mageml-ci-cd`, `mageml-test-pipeline` |
| Deploy an exported service to an environment | `mageml-operate-service` |
| Promote a model version, not a pipeline | `mageml-release-model` |
| Profiles and secrets each environment must have | `mageml-connect-data` |
| A person approves a block inside a run | `mageml-human-review` |

## Environments

```yaml
# environments.yaml, next to the sending project's metadata.yaml
environments:
  staging:
    url: https://staging.example.com
    api_key: "{{ env_var('STAGING_MAGE_API_KEY') }}"
    token: "{{ env_var('STAGING_MAGE_TOKEN') }}"   # a user there with the editor role
  prod:
    path: ../prod_project                          # a project on this machine
```

## Promote and decide

```bash
mage promote dev_project daily_revenue --to staging --note "adds the refunds join"
mage promotions staging_project                              # what arrived
mage promotions staging_project <id> --diff                  # each file's diff
mage promotions staging_project <id> --approve --comment "totals checked"
mage promotions staging_project <id> --rollback              # back to the files it replaced
```

- **What travels**: the pipeline's folder (`metadata.yaml`, `triggers.yaml`) and the files of
  its blocks, callbacks, conditionals, charts and extensions, with checksums, the source's
  commit and its newest change preview.
- **What never travels**: `io_config.yaml`, `requirements.txt`, templates and secrets: each
  environment keeps its own, so profiles can point at its own databases.
- **The receiver decides** whether promotions wait for approval
  (`promotions: require_approval: false` in its `metadata.yaml`, for a staging project).
  Proposing takes the editor role; approving and rolling back, admin.
- **The diff shows other pipelines** that share a block file the promotion changes:
  approving changes them too (`mageml-reuse-blocks`).

## Refused, on purpose

- Approving after a promoted file changed in the receiving project: the reviewed diff is
  no longer true. Promote again.
- Rolling back past a later applied promotion of the same pipeline, or over files edited
  since.
- Files outside the pipeline's folders, or files whose checksums don't match.

## Other ways to move pipelines

| Need | Use |
| --- | --- |
| Environments that are branches of one repository | Git: merge, and servers sync the branch (`mageml-version-control`) |
| Copy pipelines to another project once | `mage project-export <project> out.zip --pipelines a,b`, then `mage project-import <target> out.zip --dry-run`, then without `--dry-run` |
| Run a pipeline outside MageML | An exported service (`mageml-export-service`) |

`project-import` with `--mode skip` (the default) leaves the target's pipelines as they are;
`--mode replace` overwrites them. Exports leave out `io_config.yaml` and secrets too.

## Done when

| Claim | Evidence |
| --- | --- |
| The promotion arrived | `mage promotions <target project>` lists it, waiting |
| The diff was read | `mage promotions <target project> <id> --diff` shows only the intended files, and names other pipelines that share a changed block |
| It was approved by someone else | The approval's author is not the promotion's author, and it has a comment |
| It runs in the target | After approval, the pipeline passes a run in the target with the target's profiles |
| It can go back | `mage promotions <target project> <id> --rollback` is possible: no later promotion or edit of the same files is in the way |

## Gotchas

- **Profiles must exist in the target**: a promoted block naming `data_provider_profile: prod`
  fails there until the target's `io_config.yaml` has it.
- **Promotions are kept** in `.mage/promotions/<id>/` (the record, the bundle and, once
  applied, what it replaced).
- **Check before approving**: the change preview from the source and a run in staging
  (`mageml-test-pipeline`).

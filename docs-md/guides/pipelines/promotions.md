# Promotions between environments

*Move a pipeline from dev to staging to prod: proposed with its diff, approved there, and rolled back if needed.*

A promotion takes a pipeline from one MageML project to another: from a dev project to
staging, from staging to prod. The project that receives it shows what would change, file
by file, and writes nothing until someone approves it there. An applied promotion rolls
back to the files it replaced.

## Environments

The project you promote from lists where it can promote to, in `environments.yaml` next to
its `metadata.yaml`:

```yaml
environments:
  staging:
    url: https://staging.example.com
    api_key: "{{ env_var('STAGING_MAGE_API_KEY') }}"
    token: "{{ env_var('STAGING_MAGE_TOKEN') }}"
  prod:
    path: ../prod_project
```

- `url`: another MageML server. `api_key` is that server's API key and `token` the access
  token of a user there with at least the editor role (the
  [API reference](../../extensibility/api-reference/overview.md) shows how to get one). Read them
  from environment variables, as above, not written into the file.
- `path`: a MageML project on this machine, relative to this project or absolute.

An environment has one of the two.

## What a promotion carries

The pipeline's folder (`metadata.yaml`, `triggers.yaml`) and the files of its blocks,
callbacks, conditionals, charts and extensions, with:

- who proposed it, when, from which project and host, and a note;
- each file's SHA-256, checked when it arrives;
- the source's git commit, when the project is a git repository;
- the source pipeline's newest [change preview](change-previews.md), when it
  has one: the data effect of the change, as measured in the source.

Project files (`io_config.yaml`, `requirements.txt`, custom templates, secrets) do not
travel: each environment keeps its own.

## Proposing

- In MageML: **Promotions** in the menu, then **Promote a pipeline from this project**:
  the pipeline, the environment and a note.
- From the command line: `mage promote <project> <pipeline> --to <environment> --note "..."`.
- Through the API: `POST /api/promotion_requests` with `pipeline_uuid`, `environment` and
  `note`.

## Reviewing and deciding

In the receiving project, the **Promotions** page lists what arrived. A promotion opens on:

- each file added, changed or removed, with its diff against this project's file now;
- the other pipelines of this project that use a block file it changes: approving changes
  them too;
- the note, the source's commit and its change preview.

**Approve** writes the promotion's files and keeps the ones they replace. **Reject** writes
nothing. **Roll back** writes the replaced files again and removes the ones the promotion
added. The same from the command line:

```bash
mage promotions prod_project                      # list
mage promotions prod_project <id> --diff          # show one with its diff
mage promotions prod_project <id> --approve --comment "checked the totals"
mage promotions prod_project <id> --reject
mage promotions prod_project <id> --rollback
```

or `PUT /api/promotions/<id>` with `decision` (`approve`, `reject` or `rollback`) and
`comment`. Approving and rolling back take the admin role; proposing, the editor role. Each
decision is in the [audit log](../../production/authentication/audit-log.md).

The receiving project decides whether a promotion waits for approval, never the sender. To
apply them as they arrive, as a staging project might:

```yaml
promotions:
  require_approval: false
```

## What is refused

- Approving when one of the files changed in this project after the promotion arrived: the
  diff would no longer be what was reviewed. Promote again for a new diff.
- Rolling back a promotion when a later promotion of the same pipeline is applied: roll
  that one back first.
- Rolling back when a file the promotion wrote was edited since: those edits would be lost.
- A promotion with a file outside the pipeline's folder and its block folders, or whose
  files do not match their checksums.

## Where it is kept

Each promotion a project receives is kept in `.mage/promotions/<id>/`: `promotion.json`
(the record), `bundle.zip` (what arrived) and, once applied, `before.zip` (what it
replaced).

The [Promote a pipeline to prod](promote-to-prod.md) tutorial goes through it
on two projects of one machine.

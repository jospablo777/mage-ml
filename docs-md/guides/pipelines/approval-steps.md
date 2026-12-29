# Approval steps

*A block that waits for a person to approve it before it runs in triggered runs, with a timeout, notifications and a record of who decided.*

A block with an approval step waits, in triggered runs, until someone approves it. Use it
before a block that changes something hard to undo: loading prices into production,
promoting a model, sending a campaign.

## Set it

In the block's **Block settings**, check **Wait for an approval before this block runs**,
or set it in the pipeline's `metadata.yaml`:

```yaml
blocks:
- uuid: publish_prices
  configuration:
    approval:
      message: Publish the new prices?
      timeout: 24h
      on_timeout: reject
```

| Setting | Default | Meaning |
| --- | --- | --- |
| `message` | `Run block <uuid>?` | Shown to the approver: run page, notification, `mage approvals`. |
| `timeout` | `24h` | How long the run waits: seconds, or `30m`, `24h`, `2d`. |
| `on_timeout` | `reject` | `reject` fails the block; `approve` runs it. |

`approval: true` takes every default.

## What a run does

1. The blocks before it run as usual.
2. When its upstream blocks are done, the block does not start: its block run waits, and
   the pipeline's [notifications](../../observability/alerting/alerting-slack.md) go out once,
   with the message and the run.
3. Someone decides:
   - **Approve**: the block runs, then the blocks after it.
   - **Reject**: the block fails with the reason, and the run fails as for any failed
     block. The blocks after it do not run.
   - **No decision within `timeout`**: `on_timeout` decides, recorded as `timeout`.

Only triggered runs wait (schedules, API triggers, **Run@once**, backfills). Running the
block in the notebook or with `mage run` runs it without asking.

A block with an approval step runs alone, never inside a [fused
chain](pipeline-shapes.md#what-a-production-run-does-with-a-shape), so the wait happens before it.

## Decide

- **Run page**: while the run waits, the run page lists the blocks waiting, with
  **Approve** and **Reject** and a comment.
- **CLI**:

  ```bash
  mage approvals <project> [--pipeline <uuid>]
  mage approve <project> <block run id> [--reject] [--comment "why"]
  ```

  `mage approvals` prints each waiting block run's id, pipeline, run, block, since when
  and message. `mage approve` records the user of the shell as the approver.
- **API**:

  ```text
  GET /api/block_run_approvals?pipeline_uuid=<uuid>
  PUT /api/block_run_approvals/<block run id>
      {"block_run_approval": {"decision": "approve", "comment": "checked"}}
  ```

  Viewers can list; editors decide. The approver is the signed in user.

A decided block run can't be decided again.

## The record

The decision stays in the block run's metrics, under `approval`:

```json
{
  "status": "approved",
  "message": "Publish the new prices?",
  "requested_at": "2026-12-03T10:00:12+00:00",
  "decided_by": "ana",
  "decided_at": "2026-12-03T10:07:40+00:00",
  "comment": "checked the diff",
  "timeout_seconds": 86400.0,
  "on_timeout": "reject"
}
```

API decisions are also in the [audit log](../../production/authentication/audit-log.md).

## Settings that are wrong

An approval with an unknown key, an `on_timeout` other than `reject` or `approve`, or a
`timeout` that is not a duration fails the block when the run reaches it, with the reason
in the record (`decided_by: settings`). Nothing runs unapproved because of a typo.

[Approve a price load](approve-price-load.md) walks through one run.

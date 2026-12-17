---
name: mageml-human-review
description: Makes a block wait for a person to approve it in triggered runs, with a timeout, notifications and a record. Use when a step changes something hard to undo, or someone must check data before it is published.
---

# A person approves a step

An approval step holds one block in triggered runs until someone approves or rejects it.
Put it before the block that does what can't be undone: publishing prices, sending a
campaign, replacing a production table, promoting a model. The blocks before it run; the
person sees their output, then decides.

## Use another skill when

| The task | Skill |
| --- | --- |
| Checks that need no person: tests, contracts, guards | `mageml-test-pipeline`, `mageml-data-quality`, `mageml-robustness` |
| Review and approve a pipeline's promotion | `mageml-promote-pipeline` |
| Approve a model version | `mageml-release-model` |
| Who is told that a run waits | `mageml-monitor-and-alert` |
| Who may approve | `mageml-secure-project` |
| Branch without a person | `mageml-control-flow` |

## Set it

```yaml
# pipelines/<pipeline>/metadata.yaml
blocks:
- uuid: publish_prices
  type: data_exporter
  language: python
  configuration:
    approval:
      message: Publish the new prices? Check the diff in prices_diff first.
      timeout: 24h          # seconds, or 30m, 24h, 2d
      on_timeout: reject    # or approve
  upstream_blocks: [prices_diff]
  downstream_blocks: []
```

`approval: true` takes the defaults (24 hours, reject). In the UI: the block's **Block
settings**, **Wait for an approval before this block runs**.

**Give the approver something to check.** A block right before it that writes what will
change (a diff, counts, a sample) makes the decision a check instead of a guess: name it
in `message`.

## Decide

```bash
mage approvals <project> --pipeline <pipeline>       # id, run, block, since, message
mage approve <project> <block run id> --comment "diff checked: 3 prices, all within 5%"
mage approve <project> <block run id> --reject --comment "prices for CRC are zero"
```

Or on the run's page (**Approve**, **Reject**), or through the API
(`PUT /api/block_run_approvals/<id>`). Viewers can list; editors decide. A decided block
run can't be decided again (`mage approve` exits 1).

| Decision | The run |
| --- | --- |
| Approve | The block runs, then the blocks after it |
| Reject | The block fails with the comment; the blocks after it don't run; failure alerts go out |
| No decision in `timeout` | `on_timeout` decides, recorded as `timeout` |

The pipeline's notifications go out once when the wait starts (`mageml-monitor-and-alert`),
so set a channel the approvers read.

## The record

The block run keeps who decided, when, and the comment (`decided_by`, `decided_at`,
`comment`, `status`); decisions through the API are also in the audit log
(`mageml-secure-project`). Read it on the run's page, or in the block run's metrics.

## Done when

| Claim | Evidence |
| --- | --- |
| The run waits | A triggered run stops at the block, and `mage approvals <project> --pipeline <pipeline>` lists it |
| The reviewer has what they need | The approval's message says what to check and where to look |
| Both answers work | One run approved continues; one rejected stops, and nothing after the block ran |
| A forgotten approval ends | The step has a `timeout` and `on_timeout`, and a run left alone ends as configured |
| The decision is recorded | The run shows who decided, when and their comment |
| Someone is told | A notification reaches the approvers when a run starts waiting |

## Gotchas

- **Only triggered runs wait**: schedules, API triggers, run once, backfills. `mage run`
  and the editor run the block without asking. Don't test a publishing pipeline with
  `mage run` against production.
- **A rejection stays with the block run**: retrying that block run fails it again. A new
  run of the pipeline asks again.
- **A wrong setting fails the block** (an unknown key, `on_timeout: skip`, `timeout: soon`),
  recorded as `decided_by: settings`. Nothing runs unapproved because of a typo.
- **The block runs alone**, outside a fused chain, so the wait happens before it starts
  (`mageml-optimize-pipeline`).
- **Approvals don't replace checks**: tests and contracts stop bad data before a person
  sees it (`mageml-data-quality`, `mageml-robustness`). A person catches what rules can't.
- For model releases with rules and approvals, see `mageml-release-model`; for moving
  pipelines between environments with reviews, `mageml-promote-pipeline`.

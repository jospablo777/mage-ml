---
name: mageml-data-quality
description: Enforces data rules with contracts and quarantine, and watches outputs with monitors. Use when defining rules data must meet, catching breaking schema changes, or alerting on drift, missing values or stale data.
---

# Data quality in MageML

## Use another skill when

| The task | Skill |
| --- | --- |
| A check inside one block's code | `mageml-test-pipeline` (`@test`) |
| Prove rows and totals match the source | `mageml-data-correctness` |
| Who is told when a check fails | `mageml-monitor-and-alert` |
| Datasets with owners and freshness limits | `mageml-datasets` |
| Watch a model's inputs and scores | `mageml-monitor-model` |
| Personal data in columns | `mageml-sanitize-data` |

## Data contracts

A contract states what a block's output must be; MageML checks it after the block runs.

```yaml
# contracts/orders.yaml
version: 1.0.0
owner: data-engineering
description: One row per order, amounts in EUR.
on_violation: fail          # the default for every rule: fail, warn or drop
columns:
  order_id: {type: integer, nullable: false}
  amount: {type: float, min: 0, on_violation: drop}
  email: {type: string, pattern: '[^@]+@[^@]+', on_violation: drop}
  country: {type: string, values: [CR, US, DE], on_violation: warn}
unique: [order_id]
min_rows: 1
```

Attach it to the block in the pipeline's `metadata.yaml`:

```yaml
configuration:
  contract:
    name: orders
    enforcement: fail      # fail, warn or off
    version: '1'           # fails when the contract moves to 2.0.0
```

- **Start from real output**: `mage contract-draft <project> <pipeline> <block> --name orders
  --write` writes every column's type from the stored output.
- **`drop`** sends the rows that break a value rule (nullable, min, max, values, lengths,
  pattern) to a quarantine Parquet file with a `_broken_rules` column, and passes the rest
  on. Types, `required` and `unique` can't drop a row; they fail.
- **Check a stored output** against the block's contract from the command line:
  `mage contract-check <project> <pipeline> <block>` (exits 1 when broken).
- **Breaking changes**: `mage contract-compat <project> orders --base origin/main` says
  which changes break readers; a breaking one needs a new major version. Run it in CI.

Rules: `type` (`integer`, `float`, `number`, `decimal`, `string`, `boolean`, `date`,
`datetime`, `time`, `duration`, `list`, `struct`, `any`), `required`, `nullable`, `min`,
`max`, `values`, `min_length`, `max_length`, `pattern`, `unique`; table rules `unique`,
`extra_columns: forbid`, `min_rows`, `max_rows`.

## Monitors

A monitor watches one block's output across runs against a baseline:

```yaml
# monitors/daily_revenue.yaml
pipeline: daily_sales
block: daily_revenue
baseline: previous        # or run:<id>; rolling: 7 for the last 7 runs together
drift: {warn: 0.1, fail: 0.2}
missing: {max: 0.05, max_increase: 0.02}
rows: {min: 1, max_change: 0.5}
freshness: {column: day, max_age: 36h}
fail_block: false         # true: a failed check fails the block run
notify: true              # a failed check sends the pipeline's notifications
```

```bash
mage monitor-status <project> daily_revenue
mage monitor-silence <project> daily_revenue --hours 24 --reason "known backfill"
```

## Choose

| Need | Use |
| --- | --- |
| Rules every row must meet, at the block | A contract (`fail`), or `drop` with quarantine where partial data is fine |
| A signal that a whole output changed shape or volume | A monitor |
| Consumers know when data is stale | A registered dataset's `max_age`, or a monitor's `freshness` |
| Results must not change across a refactor | Golden runs (`mageml-test-pipeline`) |

## Done when

| Claim | Evidence |
| --- | --- |
| The contract matches real data | `mage contract-check <project> <pipeline> <block>` exits 0 on a good run's output |
| It catches a bad row | A run with a row that breaks a rule fails (`fail`), or the row is in the quarantine file with `_broken_rules` (`drop`) |
| A breaking change is seen | `mage contract-compat <project> <name> --base origin/main` runs in CI |
| The monitor has a baseline and reports | `mage monitor-status <project> <monitor>` shows its last checks |
| A failed check reaches a person | The pipeline's notifications are set, and one forced failure arrived (`mageml-monitor-and-alert`) |

## Gotchas

- **Contracts check DataFrame outputs** (pandas and Polars) of loaders, transformers,
  exporters and custom blocks, in every language.
- **Quarantine needs local output storage**; with remote variable storage, `drop` says so.
- **Read quarantine files**: they are the bad rows, with why. Alert on their count.
- **Bump the contract's major version** for a breaking change and update the blocks' pinned
  `version` after checking them.

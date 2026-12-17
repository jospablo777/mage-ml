# Let a coding agent build a pipeline

*Install MageML's skills in a project, ask a coding agent for a pipeline, and check what it built with mage commands.*

A coding agent with MageML's [skills](agent-skills.md) builds pipelines the
way the skills teach: files it can run and test, one check per test, and proof that it
works. This tutorial gives an agent a task on sample data and checks its work. It takes
about 15 minutes; any agent that reads `AGENTS.md` or a skills folder works.

## 1. A project with data and skills

```bash
git init shop_repo && cd shop_repo
uv init --python 3.12 . && uv add mage-ml
uv run mage init shop
uv run mage examples retail shop        # customers and a year of orders, in shop/data/shop
uv run mage agents install shop
git add -A && git commit -m "A MageML project with its agent skills"
```

`mage agents install` wrote `.agents/skills/` (100 skills) and `AGENTS.md`. Add
`--skills-dir` and `--instructions-file` for a tool that reads other paths
([Agent skills](agent-skills.md#install)).

## 2. Ask for a pipeline

Start the agent in `shop_repo` and give it the task:

```text
In the MageML project shop, build a pipeline daily_revenue from
shop/data/shop/orders.parquet: completed orders and revenue in USD per day. The file
repeats some rows; count each order once. Convert currencies with USD 1.0, EUR 1.08,
CRC 0.0019. Add tests, run it, and show me the result.
```

An agent following the skills reads `AGENTS.md`, opens `mageml-build-pipeline` and
`mageml-polars` (or `mageml-python-blocks`), writes the block files and
`pipelines/daily_revenue/metadata.yaml`, and runs the checks below itself.

## 3. Check what it built

Don't take its word: the same commands it should have run answer it.

```bash
uv run mage pipelines validate shop daily_revenue
```

```text
✔ daily_revenue is valid: 2 blocks, every upstream block found, no cycle, every file there, every Python file parses.
```

```bash
uv run mage run shop daily_revenue
```

```text
Block           Seconds  Tests
load_orders        0.20  1/1 passed
daily_revenue      0.01  2/2 passed
3 tests in 2 blocks, all passed.
Recorded as pipeline run 1 (mage run-diff, mage reproduce).
Pipeline run completed.
```

```bash
uv run mage outputs show shop daily_revenue daily_revenue --rows 3
```

```text
365 rows, 3 columns, 4464 bytes as Parquet
  day: date32[day]
  orders: uint32
  revenue_usd: double
       day  orders  revenue_usd
2024-07-01      82      5770.18
2024-07-02      66      4086.10
2024-07-03      93      6083.77
```

Your numbers match these when the agent counted repeated rows once: the sample data is the
same on every machine.

## 4. Review it

Ask the agent to review its own pipeline with the `mageml-review-pipeline` checklist, or read
the blocks yourself:

- Does each block do one step, with the logic in the block?
- Do the tests check what the next step relies on (one row per day, no negative revenue)?
- Are repeated rows removed before counting, and amounts converted before summing?

Then commit the pipeline. In CI, `mage agents check shop` keeps the skills in step with
the MageML in `uv.lock`, and `mage run` proves the pipeline still works
([CI](../../production/ci-cd/overview.md)).

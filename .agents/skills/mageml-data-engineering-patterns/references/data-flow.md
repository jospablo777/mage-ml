# Data flow patterns

Pattern names from *Data Engineering Design Patterns*, Bartosz Konieczny (O'Reilly, 2025),
chapter 6. Summaries in our words; MageML mappings are MageML's.

| Pattern | The problem | In MageML | Watch out for |
| --- | --- | --- | --- |
| Local Sequencer | Run steps in order inside one job | Blocks of one pipeline, wired by `upstream_blocks`; consecutive blocks of one language fuse into one process | Where to cut blocks: one block per meaningful step, readable on its own |
| Isolated Sequencer | Run separate pipelines in order | An after-run trigger (`schedule_type: after_run` with `settings.after_pipeline`), pipeline dependencies, or partitions with `upstream:` | The downstream pipeline must know which upstream run it follows; partitions carry that |
| Aligned Fan-In | Start a step once every parent succeeded | A block with several `upstream_blocks` (trigger rule `all_success`, the default) | Many branches: one slow parent delays everything after it |
| Unaligned Fan-In | Start a step after the parents finished, however they ended | `trigger_rule: none_failed_min_one_success` (join after branches) or `all_done` (cleanup, alerts) in the block's configuration | Tell consumers the result may be partial |
| Parallel Split | Run several branches from one point | Several blocks with the same upstream block; a dynamic block (`configuration: {dynamic: true}`) fanning out per item | Branches share the machine unless they run elsewhere (executors, `resources`) |
| Exclusive Choice | Run only the branch that applies | Conditional blocks (`conditionals:` with `@condition`) gating each branch; `disabled: true` turns a block off | Logic hidden in a conditional is easy to miss: name it for its rule |
| Single Runner | One run at a time, in order | `concurrency_config: {pipeline_run_limit: 1}`; a stream with one executor | Backfills run one by one: slow |
| Concurrent Runner | Several runs at once | `pipeline_run_limit` above 1; backfills that run in parallel; `resources` limits shared across pipelines | Runs compete for the database and memory; shared state between runs breaks |

Configuration keys: `mageml-configure-pipeline`; conditionals, trigger rules and dynamic
blocks: `mageml-control-flow`; chaining pipelines: `mageml-triggers`.
How the shape of the block graph (Line, Diamond, Broadcast, Merge, ...) decides what fuses and
what a run costs: `mageml-pipeline-topologies`.

## Decisions and traps

- **Cut blocks where you would restart.** The question for each boundary is "if this fails,
  what should not run again?". Put a boundary after each expensive step, so a failure in
  the cheap step after it doesn't redo it, and between steps that fail for different
  reasons (a load and the signal that the load is done). Too many small blocks cost
  scheduling and reading time.
- **Chained pipelines must agree on time.** Two pipelines with different schedules need one
  side to skip or to wait, and that logic is easy to get wrong. Prefer a dependency on the
  data (the downstream starts when the upstream's run or partition is done) to two clocks.
- **A join of branches runs at the pace of the slowest**, and starts all its parents at
  once: 24 hourly branches are 24 loads at the same moment. Limit how many run together,
  or run each branch when its hour closes and join once at the end.
- **A result built from some of its parents must say which.** If a step runs after a
  failed branch, write how complete the result is (12 of 24 hours) where consumers read it,
  or they treat a half day as a low day.
- **A slow branch blocks the next run** when runs wait for the previous one. Move the slow
  or flaky branch to its own pipeline, started after the main one.
- **Every conditional is a second pipeline to understand.** If the path a run takes can't
  be explained in two sentences, split the pipeline. Never hide a branch inside a block
  that then writes to different places depending on the data.
- **One run at a time makes backfills slow, and slowness accumulates**: an hourly pipeline
  that takes 90 minutes falls further behind every hour. Measure it and alert on duration,
  and backfill only the steps that need it.
- **Parallel runs share what you forgot they share**: a staging table, a temporary file
  name, a connection limit. Give each run its own (the partition in the name), and cap the
  runs with `concurrency_config` so a backfill doesn't starve other pipelines.

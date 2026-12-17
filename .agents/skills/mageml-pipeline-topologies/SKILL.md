---
name: mageml-pipeline-topologies
description: Names the seven pipeline shapes and what each costs, from MageML's shape study. Use when choosing how blocks connect, mixing languages, restructuring a slow or tangled pipeline, or explaining why one fuses and another doesn't.
---

# Pipeline topologies

How blocks connect decides how a production run executes them: blocks in a line fuse into
one process and pass data in memory; a run of one language compiles into one program; every
branch, join and language switch is a boundary where data is stored or converted. MageML's
shape study ran thousands of generated pipelines in pandas, Polars, R and Rust to measure it
(sources below). Design the shape first (`mageml-design-pipeline`); this skill says which
shape and why.

## Use another skill when

| The task | Skill |
| --- | --- |
| Design the whole pipeline, not only its shape | `mageml-design-pipeline` |
| Measure a pipeline that exists and fix its largest cost | `mageml-optimize-pipeline` |
| Mix Python, R, Rust and SQL blocks | `mageml-polyglot-pipeline` |
| Branches, joins and fan-out as control flow | `mageml-control-flow` |
| Fusion and resource settings | `mageml-configure-pipeline` |

## The seven shapes

| Shape | Looks like | What fuses | Use for |
| --- | --- | --- | --- |
| **Line** | `load → clean → enrich → export` | The whole line, one process | Steps that each need the previous one's result: most pipelines |
| **Parallel lines** | Lines that share nothing | Each line; the lines run side by side | Unrelated feeds in one pipeline |
| **Diamond** | `load → (revenue, margin) → scorecard` | Each branch alone; the join reads storage | Two views of one table, joined again |
| **Broadcast** | `load → (A, B, C)` | Nothing past the root; consumers side by side | Several reports from one extract |
| **Merge** | `(customers, orders, sessions) → join` | The roots side by side, then the join | Combining sources |
| **Lattice** | Layers where each block reads the whole layer before | Almost nothing | Rarely needed: restructure |
| **Thicket** | Edges that skip around | Only the stretches that are lines | Grown pipelines: flatten |

See a pipeline's shape:

```bash
mage pipelines graph <project> <pipeline>
```

It draws the blocks in layers with what each waits for. A block fuses with its upstream
block when that block has it as its only consumer and it has no other input.

## What the study measured

- **Fusion is the biggest lever.** A 16-block Line ran in 2.5 to 3 s fused in every language,
  35 to 97 s block by block (14 to 32 times faster). Fused, a block adds about 0.06 s (pandas),
  0.25 s (R) and nothing measurable in a compiled Rust chain. Production runs fuse by default;
  never set `block_fusion: off` without a reason.
- **Language switches cost.** pandas and Polars switch for free (one Python process); a
  switch into Rust about 0.3 s; into R close to a second from pandas.
- **Branches don't fuse.** A Broadcast or Merge of width 2 or more runs the same fused or
  not; going from one consumer to two adds about 1.2 s (a second stage), each further branch
  about 0.1 s since branches run side by side.
- **Up to a million rows, a run's fixed cost dominates** (about 1.7 s: scheduler, process,
  storing outputs). Rust has the lowest cost per row and was the fastest at a million rows.
- **Correctness held everywhere**: 200 of 200 shapes and language mixes gave the same
  answer fused and block by block, also with 0 and 1 rows.

## Rules

- Prefer Lines; turn a Thicket into Lines and a Lattice into one block per layer.
- Group blocks of one language: alternating languages pays a switch at every block.
- Give a whole heavy run of steps to Rust, not one block between Python blocks (a single
  Rust step was slower than pandas).
- Use R for what only R does, as a run of R blocks; short R steps pay R's start each time.
- Keep a Broadcast's shared table narrow: each consumer reads it again from storage.
- In pandas, keep text as `str` (pandas 3's default), not `object`: an object column makes a
  fused stage store and reload the frame.
- Score tree models with their own library (XGBoost and CatBoost were 2.5 and 7.5 times
  faster than through ONNX); use the GPU only for dense models on large batches.

## Check a shape change

```bash
mage verify-fusion <project> <pipeline> --yes     # block by block and fused: every output the same
mage run-timeline <project> <run_id>              # where a run's time went, block by block
```

`verify-fusion` prints the fused stages (`Stage 1: load_accounts -> legacy_scoring ->
check_scores`) and compares every block's stored output; it runs the pipeline twice, exporters
included. Compare medians of several runs before and after, not one run each
(`mageml-optimize-pipeline`).

## Anti-patterns

| Shape | Why it hurts | Instead |
| --- | --- | --- |
| Alternating languages block by block | A conversion and a process per switch | Group each language's blocks |
| One Rust block in a Python pipeline | Data crosses into Rust and back | The whole heavy run in Rust, or none |
| Short R steps between other languages | R's start (0.7 s and more) each time | Python or Rust, or a run of R blocks |
| A Lattice | Nothing fuses; every edge goes through storage | A Line per layer, or one block per layer |
| A wide Broadcast of a large table | Each consumer rereads the table | Consumers of the same columns as one block, or a narrower table first |
| `block_fusion: off` in production | 2 to 4.7 times the run time | The default; `fusion: false` on one block if needed |

## Done when

| Claim | Evidence |
| --- | --- |
| The shape is named | `mage pipelines graph <project> <pipeline>` shows it, and you can say which of the seven it is |
| A reshape changed no result | `mage verify-fusion <project> <pipeline> --yes` passes |
| A reshape paid off | `mage run-timeline <project> <run_id>` before and after, on the same data, shows the lower time |
| Languages are grouped | No block of one language sits alone between blocks of another without a reason written down |

## Gotchas

- **A shape that is fast in the editor says nothing**: the editor runs block by block and
  never fuses. Measure a triggered run or `mage run`.
- **Under about a million rows the shape hardly matters**: the run's fixed cost dominates.
  Don't reshape a small pipeline for speed.
- **A block that declares `resources` runs outside fusion**, so one such block splits a
  Line into two stages.
- **Reshaping can change row order**: a join that was a line step may now read from
  storage. Sort where order matters, then compare outputs.

Sources: the guide
https://github.com/jospablo777/mage-ml/blob/main/docs-md/guides/pipelines/pipeline-shapes.md
and the study's method, results and reproduction
https://github.com/jospablo777/mage-ml/blob/main/docs-md/development/compilation-study.md
(results in `integration_tests/topologies/results`).

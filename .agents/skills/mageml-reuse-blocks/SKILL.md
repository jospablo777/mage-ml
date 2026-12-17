---
name: mageml-reuse-blocks
description: Reuses one step across pipelines with shared blocks, replicas, templates and global data products. Use when the same logic appears in several pipelines, a change to a shared block must not break another, or teams share outputs.
---

# Reuse a step across pipelines

Pick the reuse that matches what is shared: the code, a pattern of code, or the output.

| Shared | Use | Changes reach |
| --- | --- | --- |
| The same block, same code, in several pipelines | A shared block file (drag from **Files**, or the block search) | Every pipeline that uses it, at once |
| The same block twice in one pipeline, other inputs | A replica (**Replicate** in the block's menu) | Both, since the replica reads the original's code |
| A pattern with variations (a loader per source) | A block template in `custom_templates/` | Only new blocks made from it |
| The result, computed once, read by many pipelines | A global data product | Readers get the latest output; the source reruns only when stale |
| Small helper functions | A module in `utils/`, imported by blocks | Every importer |

## Use another skill when

| The task | Skill |
| --- | --- |
| A value that differs per run or per pipeline | `mageml-variables` |
| Packages that helpers in `utils/` need | `mageml-python-environments` |
| An output people outside the pipeline rely on | `mageml-datasets` |
| Start one pipeline after another | `mageml-triggers` |
| Move pipelines between environments or projects | `mageml-promote-pipeline` |

## Shared blocks

A block file in `transformers/dedupe_orders.py` listed in two pipelines' `metadata.yaml`
is one block: the editor shows `<> 2 pipelines` on it.

- **An edit changes every pipeline that uses it.** Before changing one, list its users
  (the block's header, or `grep -rl "uuid: dedupe_orders" pipelines/`) and run each
  (`mage run`), or detach it.
- **Detach** (block menu) copies it into a new file for this pipeline only; supported for
  loaders, transformers, exporters, sensors and custom blocks in batch and streaming
  pipelines.

## Templates

Templates are files in `custom_templates/blocks/<uuid>/` (and `pipelines/<uuid>/`), made in
**Templates > New block template** and versioned with the project. A block made from one
is a copy: later template changes don't reach it. Use them for a standard loader or
exporter whose source changes between pipelines.

## Global data products

A global data product names a pipeline whose outputs other pipelines read
(`global_data_products.yaml`): a reader adds a **Global data product** block, which reuses
the last output when it is fresh and runs the source pipeline when it is older than
`outdated_after` (for example `{hours: 24}`). Use it for a shared dimension (customers,
calendars) that several pipelines need, so it is computed once a day instead of in each.

## The rule for helpers

Logic belongs in the block that does it: the pipeline graph, the block's tests and lineage
then show what happens. `utils/` holds small functions several blocks call (a date parser,
a client builder); a block whose body only calls `utils.process_orders(df)` hides the
pipeline and is an anti-pattern (`mageml-review-pipeline`).

## Done when

| Claim | Evidence |
| --- | --- |
| The kind of reuse matches what is shared | Code shared: a shared block; a pattern: a template; a result: a global data product |
| Every user of a shared block still works | `grep -ln "<block uuid>" pipelines/*/metadata.yaml` lists them, and `mage run` passes for each |
| The step still reads in a block | No block was reduced to one call into `utils/` |
| A shared result is fresh | The global data product's readers get an output newer than its limit |

## Gotchas

- **Replicas and dynamic blocks don't take trigger rules** (`mageml-control-flow`).
- **A shared block's outputs are per pipeline**: each pipeline stores its own run's output.
- **Across projects**, export pipelines with `mage project-export` and import with
  `mage project-import`; shared blocks are copied, not linked.
- **Templates with secrets**: keep credentials in profiles, never in a template.

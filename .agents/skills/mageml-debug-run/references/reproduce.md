# Rerun a past run exactly

Every recorded run keeps a run record: the code of the project as it ran (each file stored
once, by content), the Python, MageML and package versions, the variables and execution
date, and a digest of each block's outputs. Records live in
`MAGE_DATA_DIR/<project>/.run_records`.

## What changed between two runs

```bash
mage runs list <project> --pipeline <pipeline>     # the run ids
mage run-diff <project> <pipeline> <good_run_id> <bad_run_id>
```

```text
Pipeline runs 9 and 11:
- Code changed: transformers/geo_nearest.py
- Environment: the same.
- Variables changed: execution_date
- Output of geo_nearest: differs
- Output of geo_points: same
--- a/transformers/geo_nearest.py
+++ b/transformers/geo_nearest.py
-    joined['distance_km'] = (joined.pop('distance_m') / 1000).round(2)
+    joined['distance_km'] = (joined.pop('distance_m') / 1000).round(1)
```

Read it top down: changed code or packages explain a changed output; the same code,
packages and variables with a changed output point at the input data. The first block
whose output differs is where to look. `--json` gives the same for a script.

## Run it again as it ran

```bash
mage reproduce <project> <pipeline> <run_id> --yes --report reproduction.json
```

It restores the recorded code into a temporary copy of the project, runs the pipeline
there with the run's variables and execution date, and compares every block's outputs with
the original's. The project's own files don't change.

| Result | Means |
| --- | --- |
| `Reproduced.` | The recorded code gives the same outputs: a later difference came from a code, package or data change since |
| A block differs | The same code gives another output now: the input data changed, or the block isn't deterministic (time, randomness, unordered results) |
| `same ... by its recorded digests` | A later `mage run` replaced the original's stored outputs; the reproduction matched the recorded digests |
| `not compared` | The values to compare are gone (replaced, and digests differ), or a type can't be compared |

## Gotchas

- **Exporters write again**: reproduce runs the whole pipeline. Point it at a dev
  destination (variables, profiles) or ask before running against shared tables.
- **Packages aren't restored**: the report lists the packages that changed since; install
  the recorded versions to rule them out.
- **`mage run` keeps one copy of each output**: runs from triggers keep outputs per run,
  so they compare by value long after; `mage run` runs compare by digest once replaced.
- **Records only exist for recorded runs**: triggered runs and `mage run` record; editor
  runs don't.
- Records are never removed yet (`mageml-free-disk-space`).

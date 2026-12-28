---
name: mageml-free-disk-space
description: Finds what fills the disk on a MageML machine and frees it safely, then caps it. Use when a disk is full, runs fail with "No space left on device", or Rust builds, environments, outputs or logs grow.
---

# Free disk space

## Use another skill when

| The task | Skill |
| --- | --- |
| Routine upkeep before the disk fills | `mageml-maintain-project` |
| Outputs and logs in object storage instead | `mageml-run-server` |
| The Rust build cache's settings | `mageml-rust-environment` |
| A slot that keeps the database's log | `mageml-postgres`, `mageml-cdc` |
| A full disk already broke something | `mageml-troubleshoot` |
| Back up before deleting state | `mageml-backup-and-restore` |

## Measure first

```bash
df -h .                                        # how full the disk is
mage storage show --project <project>          # MageML's areas, and what can go
mage storage show --project <project> --items  # each item, with why it can or can't go
mage clean-cached-variables <project> --dry-run  # old block outputs, with sizes
```

| Area | Where | Grows with |
| --- | --- | --- |
| Rust block builds | `MAGE_RUST_TARGET_DIR` (`~/.cache/mage/rust/target`) | Every Rust block and crate feature; tens of GB |
| Block environments | `MAGE_ENVIRONMENTS_DIR` (`~/.cache/mage/environments`) | Python workers and pipeline environments |
| Block outputs | `MAGE_DATA_DIR/<project>` (`~/.mage_data/<project>`) | Every run's stored outputs, per partition |
| Run logs | The same folder, `pipelines/<pipeline>/.logs` | Runs, chatty blocks |
| Engine run folders | `<project>/.mage/run`, `triggers`, `dev`, `build`, `deploy` | `mage run`, streams, service builds |
| Run records | `MAGE_DATA_DIR/<project>/.run_records` | A manifest per run (files are stored once); kept `MAGE_RUN_RECORDS_RETENTION_DAYS` (30), pruned daily and by `mage storage clean --area run_records` |
| The metadata database | `mage-ai.db` in the data folder, or PostgreSQL | Pipeline and block runs, audit log |

## Free it, safest first

```bash
mage storage clean --project <project> --dry-run    # read what would go
mage storage clean --project <project>              # what nothing uses: old builds, orphan environments
mage clean-cached-variables <project> --older-than 30d --dry-run
mage clean-cached-variables <project> --older-than 30d
mage clean-old-logs <project>                       # needs logging_config.retention_period
mage storage clean --area rust_builds --all         # also shared Rust dependencies: next build is slow
```

- **`storage clean` leaves what is in use**: a running build, run or worker keeps its
  files. Blocks whose builds went build again when they run.
- **Block outputs feed reruns and previews**: `clean-cached-variables` removes what
  `mage run-diff`, previews and partition reruns compare with. Keep recent ones.
- **Not MageML's**: Docker images and build caches (`docker system df`, then
  `docker builder prune`), package caches (`uv cache prune`), and your own data files.
  Check `du -sh * | sort -h` in the data folder before deleting by hand.

## Keep it from filling again

| Setting | Where | Does |
| --- | --- | --- |
| `variables_retention_period: 30d` | Project `metadata.yaml` | The age `clean-cached-variables` removes by default |
| `clean_after_success: true` | A pipeline's `metadata.yaml` | Removes a run's outputs when it completes. Not where other pipelines, reports or datasets read them |
| `logging_config: {retention_period: 14d}` | Project `metadata.yaml` | What `clean-old-logs` removes |
| `MAGE_RUST_TARGET_MAX_GB` (30) | Environment | Rust build folder cap, applied after builds (0 for none) |
| `MAGE_RUST_BINARY_CACHE_MB` (5000) | Environment | Cap on built Rust block programs |
| A daily trigger or cron | Your scheduler | Runs the clean commands above |

Remote block outputs (`remote_variables_dir: s3://...`) move outputs off the machine; set a
lifecycle rule on the bucket (`mageml-object-storage`). Routine upkeep: `mageml-maintain-project`.

## Done when

| Claim | Evidence |
| --- | --- |
| You know what takes the room | `mage storage show --project <project> --items` was read before anything was deleted |
| Only safe things went | Each clean ran with `--dry-run` first, and nothing a run or a rollback needs was removed |
| Space is back | `df -h` shows the free space, with the number before and after |
| MageML still works | `mage doctor <project>` reports no problem, and a pipeline run passes |
| It won't fill again | Retention for outputs and logs is set, and something alerts before the disk is full |

## Gotchas

- **A full disk breaks SQLite first**: `database or disk is full` stops the server and
  scheduler. Free space, then start again; consider PostgreSQL for a team server
  (`mageml-run-server`).
- **The Rust cap can't shrink shared dependencies**: when they alone are over
  `MAGE_RUST_TARGET_MAX_GB`, nothing is removed; `--all` or a higher cap is the way out.
- **Deleting by hand under `.mage/` or the environments folder** while runs are going can
  break them; use `mage storage clean`, which skips what is in use.
- **macOS reports space slowly**: APFS snapshots keep deleted files until they expire
  (`tmutil listlocalsnapshots /`) (`mageml-run-on-macos`).

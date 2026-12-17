---
name: mageml-maintain-project
description: Keeps a MageML project healthy over months, with upgrades, cleanup, secret rotation and pruning. Use when doing routine upkeep, disk or runs pile up, secrets must rotate, or after an upgrade.
---

# Maintain a project

A project gathers outputs, logs, environments and triggers nobody uses. A short routine
keeps it lean and current.

## Monthly routine

```bash
mage doctor                                    # what must be fixed
mage upgrade-check                             # a newer release? (exit 1 when there is one)
mage storage show --project <project>          # what takes room, and what can go
mage clean-cached-variables <project> --dry-run   # old block outputs, with sizes
mage clean-old-logs <project>                  # logs past logging_config.retention_period
mage agents check <project>                    # agent skills match the installed MageML
mage tui <project>                             # every pipeline's state at a glance
```

| Task | How |
| --- | --- |
| Upgrade MageML | `mageml-migrate`: notes, backup, upgrade, golden comparisons |
| Free disk | `mage storage clean --project <project> --dry-run`, then without it; `mage clean-cached-variables <project> --older-than 30d` (`mageml-free-disk-space`) |
| Retention by default | `variables_retention_period` and `logging_config.retention_period` in `metadata.yaml` |
| Rotate a secret | Set the new value at the source, then `mage secrets set <project> <name>`; runs read it at their next start |
| Prune triggers | `mage triggers list <project>`: turn off what nobody needs (`mage triggers off`), delete in the UI |
| Prune pipelines | A pipeline with no runs in months and no readers: export it (`mage project-export`) and remove it |
| Refresh locks | `uv lock --upgrade` for workers, `mage r sync`, `cargo update` in `rust/`: in a branch, with golden comparisons |
| Dependency advisories | `uv pip list --outdated`; upgrade in a branch and compare |

## After an upgrade

1. `mage doctor` and `mage status <project>`.
2. `mage pipelines validate` for each pipeline; `mage rust build <project>` when it has Rust
   blocks; `mage r status` for R.
3. A golden comparison for each important pipeline (`mageml-migrate`).
4. `mage agents install <project>` for the new skills.

## Gotchas

- **`clean-cached-variables` removes outputs reruns and previews compare with**: keep the
  last good runs of pipelines with golden files or monitors.
- **A secret rotated at the source before MageML** breaks the runs in between: set both in
  one change window, or keep the old credential valid until runs pass.
- **Unused Rust builds and environments** grow fast; `mage storage show --all` includes the
  shared Rust dependencies, which then build again.

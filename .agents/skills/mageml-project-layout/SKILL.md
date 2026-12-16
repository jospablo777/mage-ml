---
name: mageml-project-layout
description: Explains a MageML project's folders and every YAML, TOML and lock file in it (project and pipeline metadata.yaml, io_config.yaml, triggers.yaml, services, workers, R and Rust environments, contracts, monitors, apps, reports, datasets), what each controls, who writes it and which skill changes it. Use when exploring an unfamiliar MageML project, deciding where a file goes, or before editing any MageML config file.
---

# A MageML project's files

A project is a folder created by `mage init`. Everything in it is code or configuration, kept
in git; runs, outputs, logs and secrets live elsewhere (the data folder, see
`mageml-setup-project`).

## Folders

| Folder | Holds | Skill |
| --- | --- | --- |
| `pipelines/<pipeline>/` | `metadata.yaml` (the blocks and settings), `triggers.yaml`, `README.md` | `mageml-build-pipeline` |
| `data_loaders/`, `transformers/`, `data_exporters/` | Block files: `.py`, `.sql`, `.r`, `.rs`; subfolders allowed | language skills |
| `custom/` (singular), `sensors/`, `conditionals/`, `callbacks/` | Those block types | `mageml-control-flow` |
| `scratchpads/`, `charts/`, `extensions/` | Scratch code, chart blocks, extensions such as Great Expectations | |
| `utils/` | Python modules blocks import | `mageml-python-dependencies` |
| `dbt/` | dbt projects | `mageml-dbt` |
| `python_workers/<name>/` | A Python environment of its own (`pyproject.toml`, `uv.lock`) | `mageml-python-dependencies` |
| `r/` | The R environment (`rproject.toml`, `rv.lock`) | `mageml-r-environment` |
| `rust/` | The Rust environment (`Cargo.toml`, `Cargo.lock`, `rust-toolchain.toml`) | `mageml-rust-environment` |
| `services/<name>/` | An exported service (`service.yaml`, `service.lock`, `environments/<env>.yaml`) | `mageml-export-service` |
| `contracts/`, `monitors/`, `golden/` | Data contracts, output monitors, golden fingerprints (`<name>.yaml`) | `mageml-data-quality`, `mageml-test-pipeline` |
| `apps/<name>/`, `reports/<name>/` | Data apps (`app.yaml`) and scheduled reports (`report.yaml`) | `mageml-analyze-data` |
| `.mage/` | Builds, locks and state MageML writes; mostly git-ignored | don't edit |

## Files at the project's root

| File | Controls | Written by |
| --- | --- | --- |
| `metadata.yaml` | The project: `variables_dir`, retention, `retry_config`, `resources`, executor configs, notifications, logging, features | you; `mage init` |
| `io_config.yaml` | Connection profiles for blocks (databases, storage) | you; secrets through `mage_secret_var` |
| `requirements.txt` | Python packages a Docker or cloud deployment installs at server start; in a uv project, add packages with `uv add` instead | you |
| `datasets.yaml`, `shares.yaml` | Datasets and their Delta Sharing shares | you or the UI |
| `environments.yaml` | Where pipelines can be promoted to | you |
| `pipeline_services.yaml` | Services of older projects (now `services/<name>/`) | `mage service migrate` moves them |

## Who writes what

- **You (or an agent) write** block files, `metadata.yaml` files, `io_config.yaml`,
  `triggers.yaml`, contracts and monitors. The editor writes the same files; read before
  writing, and keep keys you don't change.
- **MageML writes** locks (`uv.lock`, `rv.lock`, `Cargo.lock`, `service.lock`), `.mage/`
  and the data folder. Change locks with their commands (`mage workers prepare`,
  `mage r sync`, `mage rust add`, `mage service build`), not by hand.

## Gotchas

- **`custom/` is singular**; every other block folder is the type plus `s`.
- **`triggers.yaml` is the source of truth for triggers in code**: the scheduler syncs it into
  the database. A trigger created only in the UI is not in the file unless the pipeline saves
  triggers in code (`mageml-schedule-pipeline`).
- **`io_config.yaml` is code**: commit it, with every secret as `mage_secret_var('<name>')`
  or `env_var('<NAME>')`, never a literal.
- **Pipelines share block files.** A block file is not inside a pipeline's folder; several
  pipelines can list it. Search `pipelines/*/metadata.yaml` before moving or deleting one.

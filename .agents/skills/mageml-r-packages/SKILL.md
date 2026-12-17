---
name: mageml-r-packages
description: Adds, pins and syncs the R packages R blocks use, with rv and rv.lock. Use when an R block needs a package, a version must be pinned or upgraded, or R blocks stop because the library is out of sync.
---

# R packages with rv

The project's R environment is an rv project in `<project>/r`:

| File | Holds | Commit |
| --- | --- | --- |
| `r/rproject.toml` | The R version, repositories and packages | yes |
| `r/rv.lock` | The exact versions installed | yes |
| `r/rv/library` | The installed packages | no (git-ignored) |

## Use another skill when

| The task | Skill |
| --- | --- |
| R or rv is missing, or the environment won't build | `mageml-r-environment` |
| Use the package in a block | `mageml-r-blocks` |
| Python packages | `mageml-python-environments` |
| Rust crates | `mageml-rust-environment` |
| Packages for a report or a Shiny app | `mageml-reports`, `mageml-data-apps` |

## Add a package

Either through MageML (from anywhere) or with rv in the `r` folder:

```bash
mage r add janitor pointblank --project <project>
```

```bash
cd <project>/r
rv add janitor
rv add --git https://github.com/r-lib/rematch2.git --tag v2.1.2 rematch2
rv add --path ../packages/ourtools ourtools
```

Then load it in the block with `library()`. Bioconductor: add its repository for your R
version first (`rv configure repository add bioc --url ...`), then `rv add`.

## Pin and upgrade

- **An older version**: add a dated CRAN snapshot (Posit Package Manager) as a repository and
  take the package from it, or `mage r add <pkg> --snapshot 2026-06-02`.
- **See before upgrading**: `rv upgrade --dry-run`; then `rv upgrade` writes the new
  versions to `rv.lock`. Run the R blocks' pipelines after an upgrade.
- **Inspect**: `rv tree` (dependencies), `rv plan` (what a sync would change).
- **Remove**: `rv remove janitor`.

## Reproduce on another machine

After a pull, install exactly the locked versions:

```bash
mage r sync <project>
```

Until then, R blocks stop with "The R library ... is not synced with rv.lock". In a
deployment where installing on start is fine, `MAGE_R_SYNC=auto` syncs before the first R
block.

## Done when

| Claim | Evidence |
| --- | --- |
| The package is installed and locked | `r/rproject.toml` names it and `r/rv.lock` has its version; both are committed |
| The library matches the lock | `mage r status <project>` reports the library in step, and `mage r sync <project>` changes nothing |
| The block loads it | `mage run <project> <pipeline> --block-uuid <block>` passes with `library(<package>)` |
| An upgrade changed no result | After `rv upgrade`, the pipeline's tests pass and `mage golden compare <project> <pipeline>` exits 0 |

## Gotchas

- **Always change packages through rv** (`rv add`, `rv remove`, `mage r add`); editing
  `rv.lock` by hand breaks the check. Editing `rproject.toml` is fine, followed by `rv sync`.
- **A package that failed to install is still in `rproject.toml`.** Fix the cause (often a
  missing system library on Linux) and `rv sync`, or `rv remove` it.
- **Named environments** (`r_environments/<name>/`) have their own files: run rv in that
  folder, or `mage r add ... --environment <name>`.
- **Keep the exchange packages** (`arrow`, `bit64`, `jsonlite`, `tibble`): MageML needs them
  to pass data to and from R.

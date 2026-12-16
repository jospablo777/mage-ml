---
name: mageml-rv
description: Manages the R packages of a MageML project with rv (rproject.toml and rv.lock in <project>/r), adding CRAN, Git, Bioconductor and local packages, pinning versions with dated snapshots, upgrading, and syncing the library on another machine. Use when an R block needs a package, a package version must be pinned or upgraded, R blocks stop because the library is not synced with rv.lock, or an R environment must be reproduced elsewhere.
---

# R packages with rv

The project's R environment is an rv project in `<project>/r`:

| File | Holds | Commit |
| --- | --- | --- |
| `r/rproject.toml` | The R version, repositories and packages | yes |
| `r/rv.lock` | The exact versions installed | yes |
| `r/rv/library` | The installed packages | no (git-ignored) |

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

## Gotchas

- **Always change packages through rv** (`rv add`, `rv remove`, `mage r add`); editing
  `rv.lock` by hand breaks the check. Editing `rproject.toml` is fine, followed by `rv sync`.
- **A package that failed to install is still in `rproject.toml`.** Fix the cause (often a
  missing system library on Linux) and `rv sync`, or `rv remove` it.
- **Named environments** (`r_environments/<name>/`) have their own files: run rv in that
  folder, or `mage r add ... --environment <name>`.
- **Keep the exchange packages** (`arrow`, `bit64`, `jsonlite`, `tibble`): MageML needs them
  to pass data to and from R.

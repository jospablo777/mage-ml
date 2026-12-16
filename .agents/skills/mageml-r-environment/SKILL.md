---
name: mageml-r-environment
description: Installs R and rv for MageML, creates and checks a project's R environment (mage r setup, init, status, sync), chooses R versions with rig and keeps several named R environments. Use when R blocks can't run, Rscript or rv is missing, a project needs R set up for the first time, another R version is needed, or R blocks fail with a version or library mismatch.
---

# Set up R for MageML

R blocks need R (4.6 by default), rv (the package manager) and the project's R environment
in `<project>/r`. Packages themselves: `mageml-rv`.

## Steps

1. **Check what is there.** It prints the install command for whatever is missing:

   ```bash
   mage r setup <project>
   ```

2. **Install R** with rig, which keeps versions side by side (macOS `brew install r-rig`;
   Linux, rig's release tarball; then `rig add 4.6` and `rig default 4.6`), or from CRAN.
   Distributions' own R may be too old.

3. **Install rv**: macOS `brew install rv-r`; Linux, rv's install script from its GitHub
   repository. Check with `rv --version`.

4. **Create the environment.** It writes `r/rproject.toml` and `r/rv.lock` and installs the
   tidyverse, the exchange packages (`arrow`, `bit64`, `jsonlite`, `tibble`), the database
   drivers and tidymodels, mostly as binaries:

   ```bash
   mage r init <project>
   mage r init <project> -p dplyr -p readr      # fewer packages
   mage r init <project> --install-r            # installs the R version with rig if missing
   ```

5. **Check it**, then run an R block:

   ```bash
   mage r status <project>
   ```

Done when `mage r status` says R blocks can run.

## Versions and environments

- The environment's R version is `r_version` in `r/rproject.toml`. MageML runs the `Rscript`
  on `PATH` when it matches, otherwise rig's of that version; `MAGE_RSCRIPT` names one.
- Another version for a new environment: `mage r init <project> --r-version 4.5`.
- Blocks that need other package versions or another R run in a named environment,
  `r_environments/<name>/`, chosen by the block or its pipeline:
  `mage r init <project> --environment models --r-version 4.5`.

## Settings

| Variable | Default | Does |
| --- | --- | --- |
| `MAGE_RSCRIPT` | `Rscript` on `PATH`, then rig's | The Rscript that runs R blocks |
| `MAGE_RV` | `rv` on `PATH` | The rv executable |
| `MAGE_R_SYNC` | `check` | `check` stops R blocks when the library doesn't match `rv.lock`; `auto` runs `rv sync` first |

## Gotchas

- **"The R environment is for R 4.6, but Rscript runs R 4.5"**: install that version
  (`rig add 4.6`) or change `r_version`.
- **On macOS, rig's versions run only as the default**: switch with `rig default`.
- **"compilation failed for package" on Linux**: a system library is missing; install it
  (the R packages guide lists them), then `mage r sync`.
- **Docker**: MageML's image has R 4.6, rv and the build libraries; run `mage r init` inside
  the container, in the mounted project.

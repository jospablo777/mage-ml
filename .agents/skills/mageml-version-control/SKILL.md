---
name: mageml-version-control
description: Keeps a project in Git, with what to commit and ignore, branches, reviews and servers that sync from Git. Use when committing a project, setting up its .gitignore, or making a server run what the repository holds.
---

# Keep a project in Git

The project folder is code: pipelines, blocks, settings and locks. Runs, outputs, logs and
secrets live outside it, in the data folder and the metadata database. Commit the first,
ignore the second, and let servers take code only from the repository.

## Use another skill when

| The task | Skill |
| --- | --- |
| Check a pull request automatically | `mageml-ci-cd` |
| Move pipelines between environments with review | `mageml-promote-pipeline` |
| Triggers as files | `mageml-triggers` |
| Secrets, and what must never be committed | `mageml-secure-project`, `mageml-connect-data` |
| What each file of the project is | `mageml-project-layout` |
| Back up what Git doesn't hold | `mageml-backup-and-restore` |

## Commit

| Files | Why |
| --- | --- |
| `pipelines/*/metadata.yaml`, `pipelines/*/triggers.yaml`, block files | The pipelines and their schedules (`mageml-triggers`) |
| `metadata.yaml` (the project's), `io_config.yaml` | Settings and connection profiles, secrets only as `mage_secret_var()` or `env_var()` |
| `requirements.txt`, `python_workers/*/pyproject.toml` and `uv.lock`, `r/rv.lock`, `rust/Cargo.lock` | The exact packages each environment runs with |
| Contracts, `monitors/`, `golden/`, `releases/` | Checks and baselines that tests and releases compare against |
| `services/*/service.yaml`, `service.lock`, `environments/` | What an exported service builds from |
| `.gitignore` | So no one commits what follows |

Every file and folder, with who writes it: `mageml-project-layout`.

## Ignore

`mage init` writes a `.gitignore` for these; projects made with an older MageML may lack
lines, so compare with a new project's:

| Pattern | What it is |
| --- | --- |
| `.variables/`, `mage_data/`, `logs/`, `.logs/` | Stored block outputs and logs, when they are inside the project |
| `secrets/`, `.mage_temp_profiles` | Secret keys and rendered profiles |
| `mage-ai.db*` | A SQLite metadata database inside the project |
| `/database`, `/database.wal`, `*.duckdb`, `*.duckdb.wal` | DuckDB databases |
| `.mage/build/`, `.mage/reports/`, `.mage/apps/`, `.mage/sharing/`, `.mage/*.lock` | Builds and state MageML writes |
| `services/*/.env*` | A service's local secrets |

```bash
git status --ignored --short        # what is ignored now
git check-ignore -v <file>          # which line ignores a file
git ls-files | grep -E "\.duckdb|secrets/|\.variables/"   # already committed by mistake
```

A file committed before its line was added stays tracked: `git rm --cached <file>`.

## Work in branches

1. Change pipelines on a branch, in the editor or in files; the editor writes the same
   files (`mageml-guide-ui` for the Version control panel).
2. Run what changed: `mage run`, `mage pipelines validate`, the pipeline's tests.
3. Open a pull request; CI runs the same checks without a server (`mageml-ci-cd`), and a
   reviewer uses `mageml-review-pipeline`. `mage preview` shows what the change does to
   the data.
4. Merge; servers take the new code (below).

## Servers that run what Git holds

One-way Git sync makes a server's project a copy of a branch. Set it in **Settings > Git
settings > One-way Git Sync**, or with environment variables:

```bash
GIT_REPO_LINK=git@github.com:acme/analytics.git
GIT_BRANCH=main
GIT_AUTH_TYPE=ssh                 # ssh, https or oauth
GIT_SSH_PRIVATE_KEY=<base64>      # from a secret store; GIT_ACCESS_TOKEN for https
GIT_SYNC_ON_START=1               # sync when the server starts
GIT_SYNC_ON_PIPELINE_RUN=1        # and before each triggered run
```

- **A sync overwrites every local change** on that server with the branch: never edit
  pipelines on a synced server; edit on a branch and merge.
- Environment variables win over the UI's Git settings unless
  `GIT_OVERWRITE_WITH_PROJECT_SETTINGS=1`.
- Submodules sync one level deep, with `GIT_SYNC_SUBMODULES=1`.
- Promotion between environments with review (dev to prod) is another path:
  `mageml-promote-pipeline`.

## Done when

| Claim | Evidence |
| --- | --- |
| The project is in Git, whole | A fresh clone plus `uv sync` runs `mage pipelines validate` for every pipeline |
| Nothing secret or generated is tracked | `git ls-files` shows no data folder, database file, `.env`, key or `.mage/build` |
| Locks are committed | `uv.lock`, worker locks, `r/rv.lock` and `rust/Cargo.lock` are tracked and match their manifests |
| Triggers are in code | Each pipeline's schedules are in its `triggers.yaml` |
| Servers run what Git holds | A server's code equals its branch, and nobody edits there |

## Gotchas

- **Triggers made in the UI live in the database**, not in Git, unless saved to
  `triggers.yaml`; `mage triggers show` says where each is defined.
- **Locks change with their commands** (`mage workers prepare`, `mage r sync`, `uv lock`),
  never by hand; commit the lock with the change that needed it.
- **Notebook-style scratchpads** (`scratchpads/`) are code too; commit or delete them, don't
  leave secrets in them.
- **Large data files don't belong in Git**: put them in object storage
  (`mageml-object-storage`) and read them by path.

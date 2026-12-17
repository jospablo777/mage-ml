---
name: mageml-setup-machine
description: Prepares a fresh machine for MageML in order, with uv, MageML, R, Rust and Docker, each checked. Use when setting up a new laptop, server, CI runner or container image for MageML.
---

# Set up a machine for MageML

Install only what the project's blocks use, in this order, and check each step before the
next: a later step's failure is easier to read when the earlier ones are known good.

| Step | Needed for | Install | Check |
| --- | --- | --- | --- |
| 1. uv | Everything | `sh -c "$(curl -LsSf https://astral.sh/uv/install.sh)"` | `uv --version` |
| 2. MageML | Everything | `uv add mage-ml` in a uv project (`mageml-setup-project`) | `uv run mage doctor <project>` |
| 3. Extras | Databases, services, syncs | `uv add "mage-ml[postgres,services]"` | `uv run mage doctor <project>` |
| 4. R and rv | R blocks | `uv run mage r setup` prints what is missing | `uv run mage r status <project>` |
| 5. Rust | Rust blocks | rustup, then `uv run mage rust init <project>` | `uv run mage rust status <project>` |
| 6. Docker | Exported services, integration tests | Docker Engine, Docker Desktop or Rancher Desktop | `docker info` |

`mage doctor` checks the project, database, disk, Python, MageML, the CLI, uv, Rust, R,
Docker and the port in one go; it exits 1 when something must be fixed:

```bash
uv run mage doctor <project>          # --json for a script
```

## Use another skill when

| The task | Skill |
| --- | --- |
| Create the project and start the server | `mageml-setup-project` |
| R, in depth | `mageml-r-environment` |
| Rust, in depth | `mageml-rust-environment` |
| A step fails and `mage doctor` doesn't say why | `mageml-troubleshoot` |
| Sample data to try it | `mageml-examples` |
| The disk is small | `mageml-free-disk-space` |

## Then by platform

| Machine | Next |
| --- | --- |
| A Mac | `mageml-run-on-macos` (Apple silicon, sleep during long runs, file limits) |
| A Linux server | `mageml-run-on-linux` (systemd, users, limits) |
| A team server | `mageml-run-server` (database, sign-in, proxy, scheduler) |
| Windows | [references/windows.md](references/windows.md): MageML runs in WSL 2 |
| No internet, a proxy, or a private package index | [references/restricted-network.md](references/restricted-network.md) |
| A CI runner | `mageml-ci-cd`: only steps 1 to 3, plus R or Rust if blocks use them |

## A container image

```dockerfile
FROM python:3.12-slim
COPY --from=ghcr.io/astral-sh/uv:latest /uv /usr/local/bin/uv
WORKDIR /app
COPY pyproject.toml uv.lock ./
RUN uv sync --locked --no-dev
COPY . .
CMD ["uv", "run", "mage", "start", "my_project", "--host", "0.0.0.0"]
```

Pin uv's image tag in real builds. Exported services make their own images
(`mageml-export-service`); this is for the MageML server itself.

## Done when

| Claim | Evidence |
| --- | --- |
| Each step was checked before the next | The check of every step you needed printed what the table says |
| MageML is sound | `uv run mage doctor <project>` exits 0 |
| Each language the project uses runs | A pipeline with a block of each language passes `uv run mage run <project> <pipeline>` |
| Nothing unneeded was installed | R, Rust and Docker are there only if the project's blocks or services use them |
| The next machine will be the same | Versions are pinned: `uv.lock`, `r/rv.lock`, `rust/rust-toolchain.toml` |

## Gotchas

- **Python 3.12 to 3.14** with prebuilt packages on Linux (x86_64, arm64) and macOS on
  Apple silicon; `uv` installs Python when the machine lacks it.
- **`pip install mage-ai` is upstream Mage**, not MageML. The package is `mage-ml`.
- **Rust's first build compiles Polars** (minutes, several GB): do it once while setting
  up (`mage rust build <project>`), not during the first scheduled run.
- **One MageML per environment**: a second install in the same Python (pip and uv mixed)
  leaves two versions fighting over the `mage` command. `uv run mage --version` shows which
  one runs.
- **Disk**: Rust builds and environments grow to tens of GB (`mageml-free-disk-space`).

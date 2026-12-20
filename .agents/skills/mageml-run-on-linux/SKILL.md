---
name: mageml-run-on-linux
description: Runs MageML on Linux servers, with supported distributions, a systemd service, users and resource limits. Use when installing MageML on Linux, running it as a service, or a block behaves differently there.
---

# MageML on Linux

MageML publishes wheels for Linux x86_64 and arm64 with glibc 2.28 or newer (Debian 10,
Ubuntu 20.04, RHEL 8 and later). Musl distributions (Alpine) have no wheels; use a glibc
image.

## Use another skill when

| The task | Skill |
| --- | --- |
| Install MageML and create a project | `mageml-setup-project`, `mageml-setup-machine` |
| The server for a team: database, proxy, sign-in | `mageml-run-server` |
| Lock it down | `mageml-secure-project` |
| The disk fills | `mageml-free-disk-space` |
| R or Rust on the machine | `mageml-r-environment`, `mageml-rust-environment` |
| It doesn't start | `mageml-troubleshoot` |

## Install

```bash
curl -LsSf https://astral.sh/uv/install.sh | sh
uv init analytics && cd analytics && uv add mage-ml mageml-engine
curl -Ls https://github.com/r-lib/rig/releases/download/latest/rig-linux-$(arch)-latest.tar.gz | sudo tar xz -C /usr/local
rig add 4.6 && rig default 4.6                                    # R, for R blocks
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh   # Rust, for Rust blocks
sudo apt install build-essential                                  # C toolchain for R packages and Rust links
```

Then `mageml-setup-project`, `mageml-r-environment`, `mageml-rust-environment`.

## Run it as a service

```ini
# /etc/systemd/system/mageml.service
[Unit]
Description=MageML
After=network-online.target

[Service]
User=mageml
WorkingDirectory=/srv/mageml/analytics
EnvironmentFile=/etc/mageml/env          # MAGE_DATABASE_CONNECTION_URL, JWT_SECRET, ...
ExecStart=/srv/mageml/analytics/.venv/bin/mage start /srv/mageml/analytics --host 0.0.0.0
Restart=on-failure
TimeoutStopSec=40                        # MAGE_SHUTDOWN_TIMEOUT_SECONDS (30) + 10
MemoryMax=16G                            # the kernel's limit; MageML's declared memory is accounting
LimitNOFILE=65536

[Install]
WantedBy=multi-user.target
```

- **A user of its own** (`mageml`), owning the project, the data folder and nothing else:
  blocks and the terminal run as that user.
- **PATH is short under systemd**: MageML finds uv in `~/.local/bin` for pipeline
  environments; give full paths for anything else blocks call.
- **Secrets in `EnvironmentFile`** readable only by root and the service user.
- **A stop that hangs**: after `MAGE_SHUTDOWN_TIMEOUT_SECONDS` (30) the server prints its
  threads' stacks to the journal, kills its processes and exits with 1. Keep
  `TimeoutStopSec` at least 10 s above it, or systemd kills the server first and the stacks
  are lost.
- Behind a reverse proxy with TLS: `mageml-run-server`.

## Resources

- MageML counts the CPUs a container or cgroup quota allows (Docker `--cpus`, a Kubernetes
  limit), not the host's.
- Declared memory in `metadata.yaml` is what the scheduler counts; the limit that protects
  the machine is the cgroup's (`MemoryMax`, a container limit) (`mageml-configure-pipeline`).
- Rust builds take tens of GB: put `~/.cache/mage` on a large disk; a full disk fails a link
  with `ld: write() failed, errno=28`.

## Drivers

- PostgreSQL, MySQL, SQL Server (through MageML's own client and the engine), ClickHouse and
  object storage need no system packages.
- An ODBC route to SQL Server (`mage-ml[mssql-odbc]`) needs unixODBC and a driver; FreeTDS's
  (`sudo apt install tdsodbc unixodbc`) works.

## Done when

| Claim | Evidence |
| --- | --- |
| It runs as a service | `systemctl status <unit>` shows it active, and it comes back after a reboot |
| It runs as its own user | The unit's `User=` owns the project and the data folder and nothing else |
| Secrets are not in the unit | They are in an `EnvironmentFile` only root and the service user can read |
| It finds its tools | Under systemd, `mage doctor <project>` finds uv, R and cargo: a triggered run of each block language passes |
| Limits protect the machine | The unit or container sets memory and CPU limits, and the project's `resources` budget fits inside them |

## Gotchas

- **uv's standalone Python builds** lack `posix_spawn(setsid=True)`; MageML's terminal works
  around it. Code of your own that needs it should use the system Python or a worker.
- **Objects of a class defined in a block** don't cross between MageML and a worker on
  another Python version; define the class in a module both import.
- **`/usr/bin/cargo` linked to rustup's proxy** is handled: MageML finds `rustc` beside the
  real cargo.
- **SELinux and AppArmor** can block the data folder or sockets; check the audit log when a
  path is refused with correct permissions.

---
name: mageml-run-on-macos
description: Runs MageML on a Mac, with Apple silicon installs, R and Rust, sleep, file limits and macOS quirks. Use when installing or running MageML on macOS, a long run stalls, or something works on Linux but not on a Mac.
---

# MageML on a Mac

MageML publishes wheels for macOS on Apple silicon (macOS 12 or newer). Most work runs as
on Linux; the differences below are the ones that bite.

## Install

```bash
curl -LsSf https://astral.sh/uv/install.sh | sh          # uv
uv init shop && cd shop && uv add mage-ml                 # MageML in a project environment
brew install r-rig && rig add 4.6 && rig default 4.6      # R, for R blocks
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh   # Rust, for Rust blocks
xcode-select --install                                    # a C toolchain, which Rust and R packages need
```

Then `mageml-setup-project` (project and server), `mageml-r-environment`,
`mageml-rust-environment`. Intel Macs have no prebuilt wheels: install from source (a clone,
uv and Rust), as the setup guide says.

## Long runs and sleep

A Mac on battery or idle sleeps, and a sleeping Mac pauses runs, timers and network
connections. For a long backfill, benchmark or build:

```bash
caffeinate -i mage run shop backfill_orders --var day=2026-01-31
```

`-i` keeps the system awake while the command runs. (`-s` alone only works on power.) A gap
in a run's logs is often sleep: `pmset -g log | grep -i sleep` shows when.

## Limits

| Limit | Symptom | Do |
| --- | --- | --- |
| Open files (macOS starts programs at 256) | "Too many open files" in big scans or many workers | The server raises its limit to 4096 at start; `ULIMIT_NO_FILE=16384 mage start ...` for more |
| Docker Desktop's memory (a VM) | Containers (Kafka, PostgreSQL) killed or slow | Raise it in Docker Desktop's settings, or run fewer services |
| Disk | Rust builds and environments grow quickly | `mage storage show`, then `mage storage clean` (`mageml-free-disk-space`) |

## macOS quirks

- **Replace a binary by removing it first**: copying over an executable that macOS already
  checked can make new launches hang; `rm` the old file, then copy the new one.
- **`/var` is a link to `/private/var`**: paths from `tempfile` may differ by that prefix;
  compare resolved paths.
- **Quarto's cache folder** may not be writable; MageML renders with a private one.
- **`host.docker.internal`** reaches the Mac from a container (Docker Desktop's own mapping;
  don't override it with `extra_hosts`).
- **Gatekeeper** blocks a binary downloaded with a browser (it carries the quarantine
  flag); installs through uv, Homebrew or `curl` don't carry it.

## Gotchas

- **Microsoft's ODBC driver isn't needed**: SQL Server works through MageML's own client
  (`pymssql` and the engine).
- **Apple silicon builds images for arm64**: set `platforms: [linux/amd64]` for services
  bound for most clouds (`mageml-operate-service`).
- **Scratch servers**: start them with `DISABLE_AUTO_BROWSER_OPEN=1` so `mage start` doesn't
  open the browser each time.

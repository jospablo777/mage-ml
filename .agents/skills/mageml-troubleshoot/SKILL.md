---
name: mageml-troubleshoot
description: Fixes MageML itself (server, editor, scheduler, database, builds, proxies), starting from mage doctor. Use when the server won't start or answer, pages are slow, the database is locked, or a setup error appears.
---

# Troubleshoot MageML

For a pipeline run that failed or gave wrong data, use `mageml-debug-run`. This skill is for
MageML itself: the server, the editor, the scheduler, the metadata database, environments
and builds.

## Use another skill when

| The task | Skill |
| --- | --- |
| A pipeline run failed or gave wrong data | `mageml-debug-run` |
| Several things are broken: what first | `mageml-triage-project` |
| Install or reinstall on a fresh machine | `mageml-setup-machine`, `mageml-setup-project` |
| The server for a team: proxies, sign-in, database | `mageml-run-server` |
| The disk is full | `mageml-free-disk-space` |
| R, Rust or Python environments | `mageml-r-environment`, `mageml-rust-environment`, `mageml-python-environments` |
| A bug in MageML's own code | `mageml-dev-fix-bug` (in MageML's repository) |

## Start with three commands

```bash
mage doctor <project>    # what MageML needs: project, database, disk, Python, CLI, uv, Rust, R, Docker, port
mage status <project>    # what runs now: server, scheduler (host, pid, heartbeat), runs, database, engine
mage config <project>    # the settings in effect and where each comes from
```

```text
✔ Database   sqlite:////srv/mage/mage-ai.db
✔ Disk       115.7 GB free where outputs go
✔ Port 6789  free for mage start
  [ok]      Scheduler  running on host-1, pid 86675; heartbeat 1s ago
  [off]     Engine     not installed (streams and services in Rust: uv pip install "mage-ml[services]")
variables_dir  /srv/mage/data/shop  (MAGE_DATA_DIR)
```

`config` answers "which database and data folder is this using", which explains most "my
runs disappeared" reports: another `MAGE_DATA_DIR`, `MAGE_DATABASE_CONNECTION_URL` or working
folder means another history. `status` checks port 6789 unless told otherwise.

## Symptoms and fixes

| Symptom | Cause and fix |
| --- | --- |
| `MageML answers on this machine only (localhost:6789)`, nothing answers from another machine | Start with `--host 0.0.0.0` or `MAGE_LISTEN_ADDRESS=0.0.0.0`, after changing the owner's default password |
| The page doesn't render on a port other than 6789 | Open `127.0.0.1:<port>`, not `localhost:<port>` |
| "This request came from a page at ..., which is not this MageML server" | Behind a proxy, pass the Host header (`proxy_set_header Host $host;`) or list the browser's address in `MAGE_ALLOWED_ORIGINS` |
| **Run block** or the terminal does nothing behind nginx | WebSockets: `proxy_http_version 1.1`, `Upgrade` and `Connection "Upgrade"` headers |
| Pages take seconds | Something holds the server's event loop: start with `MAGE_EVENT_LOOP_WATCH=1` and read the warnings with the code that held it |
| `database is locked` | SQLite on a slow or network disk: check the disk, or move the metadata to PostgreSQL (`mageml-postgres`) |
| A block stuck in running in the editor | Restart the kernel, refresh; check the machine's CPU and memory |
| `... was killed (SIGKILL), most often ... out of memory` | Read fewer rows or columns, process in chunks, declare `resources: memory` (`mageml-configure-pipeline`) |
| `... is not installed in the Python environment MageML runs in` | Install with the command shown and add it to `requirements.txt` (`mageml-python-environments`) |
| `Profile 'prod' is not in .../io_config.yaml` | Add the profile, or use one the message lists (`mageml-connect-data`) |
| `... is None because env_var('...') is not set` | Set the variable where MageML runs (the server's environment, the service, CI) |
| A Rust block fails with `Archive::children failed` or `file truncated` | A cut-off build: `mage storage clean --area rust_builds --all`, then build again |
| R or Rust blocks can't run | `mage r status`, `mage rust status` (`mageml-r-environment`, `mageml-rust-environment`) |
| `this engine cannot run ...: it was built without ...` | Install `mage-ml[services]` (or `[streaming,services]`); a source build needs the feature |
| The disk fills up | `mage storage show`, then `mage storage clean` |
| A server in Kubernetes or the cloud keeps restarting | Health checks time out: raise their timeout or initial delay |
| Runs or triggers "disappeared" | Another database or data folder: `mage config` |
| Can't reach a database on the host from MageML in Docker | Use `host.docker.internal` as the host |

## Done when

| Claim | Evidence |
| --- | --- |
| The problem is gone | The action that failed now works: the page loads, the block runs, the run starts |
| MageML is sound | `mage doctor <project>` reports no problem and `mage status <project>` shows the scheduler's heartbeat |
| The cause is known | You can say what was wrong and which setting or file fixed it |
| It stays fixed after a restart | The fix is in a file or the deployment's environment, not only in this shell |

## Gotchas

- `mage run` runs in your terminal, records the run, and starts no scheduler; scheduled and
  API runs need `mage start` running (`mageml-triggers`).
- Notebook runs in the editor don't fuse, wait for resources, or run exactly as production;
  measure and test with triggered runs or `mage run`.
- Relative paths in blocks start at the project folder, in every language and run.
- `mage run` gives blocks `execution_date` as the start of the run in UTC, not a schedule's
  time.
- `load()` of `mage_ai.io` clients stops at 10,000,000 rows and warns in the log;
  aggregate in the database, or pass `limit=`.
- SQL blocks append by default, and their output is their whole table (`mageml-sql-blocks`).
- `export()` prefixes reserved-word columns with `_` unless `allow_reserved_words=True`.

## Report a MageML problem

Include `mage doctor` and `mage status` output, the MageML version, the command or steps, and
the full error. For a slow server, the `MAGE_EVENT_LOOP_WATCH` warnings.

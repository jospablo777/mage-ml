---
name: mageml-run-server
description: Runs the MageML server for a team, with its database, data folder, sign-in, proxies, scheduler and upgrades. Use when starting a server for others, putting it behind a proxy, or upgrading one.
---

# Run the MageML server

`mage start` runs the web server and the scheduler together. Alone on a laptop the
defaults fit. For a team, decide five things: who can reach it, where its state lives,
who can sign in, how it sits behind a proxy, and how it is watched and upgraded.

## Use another skill when

| The task | Skill |
| --- | --- |
| A first install on your own machine | `mageml-setup-project` |
| systemd, users and limits on Linux; a Mac's specifics | `mageml-run-on-linux`, `mageml-run-on-macos` |
| Sign-in, roles, exposure and the audit log | `mageml-secure-project` |
| Back up and restore its state | `mageml-backup-and-restore` |
| The server won't start, or pages fail behind the proxy | `mageml-troubleshoot` |
| How its parts fit together | `mageml-architecture` |
| Run pipelines without a server at all | `mageml-export-service` |
| Move its metadata to PostgreSQL | `mageml-migrate-database` |

## Start it

```bash
mage start <project>                     # http://localhost:6789, this machine only
mage start <project> --host 0.0.0.0      # other machines too (or MAGE_LISTEN_ADDRESS)
mage status <project>                    # server answering? which host's scheduler holds it?
```

Install and first project: `mageml-setup-project`. In a container it answers on every
interface by default.

## Where its state lives

| State | Setting | For a team |
| --- | --- | --- |
| Runs, triggers, users, secrets | `MAGE_DATABASE_CONNECTION_URL` (by default SQLite, `mage-ai.db` in the data folder) | PostgreSQL 13 to 18, PgBouncer in transaction pooling works (`mageml-postgres`) |
| Block outputs, logs, the secrets' key | `MAGE_DATA_DIR` (`~/.mage_data` by default) | A persistent volume, backed up |
| Code | The project folder | A Git checkout, synced from the repository (`mageml-version-control`) |

`mage config <project>` shows which folder and database are in use, and where each setting
comes from. **Back up the secrets key** (`secrets/` in the data folder) with the database:
without it, stored secrets can't be read.

## Who can sign in

```bash
REQUIRE_USER_AUTHENTICATION=1               # the default: sign-in is on
DEFAULT_OWNER_EMAIL=<owner email>          # the first owner; otherwise admin@admin.com
DEFAULT_OWNER_PASSWORD=<from a secret store>   # otherwise random, in secrets/initial_owner_password
JWT_SECRET=<random, from a secret store>   # signs session cookies; else a key in the data folder
```

- Change the default owner's password before the server is on a network.
- LDAP, OIDC, Okta, Google and Microsoft sign-in: the authentication docs; roles: owner,
  admin, editor, viewer.
- `DISABLE_TERMINAL=1` turns off the browser terminal, which runs shell commands as the
  server's user.

## Behind a proxy

| Need | Setting |
| --- | --- |
| Served under a path (`https://tools.acme.com/mage/`) | `MAGE_BASE_PATH=mage` |
| Links in notifications and emails | `MAGE_PUBLIC_HOST=https://tools.acme.com/mage` |
| The proxy rewrites the `Host` header | `MAGE_ALLOWED_ORIGINS=https://tools.acme.com` |

The proxy must pass WebSockets (the editor's kernel and the terminal): forward `Upgrade`
and `Connection` headers, and allow long-lived connections (nginx: `proxy_read_timeout
3600s`). A page refused with "not this MageML server" names the origin to add to
`MAGE_ALLOWED_ORIGINS`.

## Scheduler and scale

| Shape | How |
| --- | --- |
| One machine | `mage start` (web server and scheduler, the default) |
| Web servers apart from the scheduler | `--instance-type web_server` on some, `--instance-type scheduler` on one |
| Two replicas on one database | Allowed: a database lease keeps one scheduler active per project (`MAGE_SCHEDULER_LEASE`, on by default); `mage status` shows the holder |
| Blocks on other machines | Executors (Kubernetes, ECS, Cloud Run) per pipeline or block (`mageml-configure-pipeline`) |
| Memory and CPU limits for blocks | `limits` in the project's `metadata.yaml` (`mageml-configure-pipeline`) |

## Watch it

| What | Where |
| --- | --- |
| Is it up | `GET /api/status`; `mage status <project>` |
| Its health report (disk, database, scheduler) | `GET /api/server_health/current`; `mage doctor` |
| Metrics | `ENABLE_PROMETHEUS=1` serves `/metrics`, with pipeline and block run counts |
| Its own logs | `SERVER_VERBOSITY` (`info` by default, or `debug`); `SERVER_LOGGING_FORMAT=json` for log collectors |
| Pipelines | `mage health <project> <pipeline>`; `mage tui <project>` |
| Disk | `mage storage show`; old logs: `mage clean-old-logs` |

## Upgrade

1. `mage upgrade-check` shows a newer release.
2. Back up the metadata database and the data folder's secrets key.
3. Install the new version with uv in the server's environment, pinned (`mageml-setup-project`).
4. Restart: the server migrates its database tables on start. With several replicas,
   stop all, start one, then the rest.
5. `mage doctor` and `mage status`; run a pipeline.

Running Docker and Kubernetes deployments: the deployment docs (`using-helm`,
`using-terraform`) and `mageml-export-service` for pipelines that run without the server.

## Done when

| Claim | Evidence |
| --- | --- |
| It answers where intended, and only there | `mage status <project>` shows the server; from another machine it is reachable through the proxy and not directly |
| Its state is on durable storage | `mage config <project>` shows the data folder and a PostgreSQL metadata database, neither on a network drive for SQLite |
| Sign-in is on and the default password is gone | `admin@admin.com` with `admin` can't sign in |
| The scheduler runs, once | `mage status <project>` shows one scheduler with a recent heartbeat |
| It is watched | Something checks `/api/status` and alerts when it fails |
| An upgrade was rehearsed | The upgrade steps ran on a copy first, after a backup |

## Gotchas

- **`--host 0.0.0.0` with sign-in turned off** (`REQUIRE_USER_AUTHENTICATION=0`) gives anyone
  on the network the editor and the terminal.
- **SQLite is for one machine**: for a shared server, replicas or a network file system, use
  PostgreSQL.
- **A second scheduler without the lease** (`MAGE_SCHEDULER_LEASE=off`, no `REDIS_URL`) runs
  every trigger twice.
- **Settings from environment variables win** over the UI's for Git; restart after changing
  environment variables.
- **The stop grace period**: a server whose stop hangs prints its threads' stacks after
  `MAGE_SHUTDOWN_TIMEOUT_SECONDS` (30) and exits. Docker kills it after 10 s and Kubernetes
  after 30 s unless told otherwise: set `--stop-timeout` or compose's `stop_grace_period`,
  the pod's `terminationGracePeriodSeconds` or systemd's `TimeoutStopSec` to at least that
  plus 10.

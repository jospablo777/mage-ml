---
name: mageml-secure-project
description: Secures a MageML project and server with sign-in, roles, secrets, exposure limits and an audit log. Use when a server goes beyond one laptop, someone asks who can see or change what, or a security review is due.
---

# Secure a project

Most exposure comes from four places: a server others can reach, accounts with more rights
than they need, credentials in files, and personal data in outputs. Check each.

## Use another skill when

| The task | Skill |
| --- | --- |
| Personal data: tags, masks, masked samples | `mageml-sanitize-data` |
| Profiles and where each secret is stored | `mageml-connect-data` |
| The server's proxy, database and sign-in setup | `mageml-run-server` |
| What is committed and what is ignored | `mageml-version-control` |
| Back up the secrets key | `mageml-backup-and-restore` |
| Rotate secrets as routine | `mageml-maintain-project` |
| Tokens for shared data | `mageml-share-data` |

## Who can reach it

| Check | Setting |
| --- | --- |
| It answers only where intended | `mage start` binds loopback outside containers; `--host 0.0.0.0` or `MAGE_LISTEN_ADDRESS` opens it; put a TLS proxy in front (`mageml-run-server`) |
| Pages from other sites can't act with a user's sign-in | Only the server's own origin, plus `MAGE_ALLOWED_ORIGINS` |
| Sign-in is on | `REQUIRE_USER_AUTHENTICATION` (on by default); never `0` on a shared server |
| Guessing passwords is slow | `MAGE_SIGN_IN_MAX_FAILURES` within `MAGE_SIGN_IN_WINDOW_SECONDS` (900) |
| Sessions end | `MAGE_ACCESS_TOKEN_EXPIRY_TIME` (seconds; 30 days by default) |
| Session cookies can't be forged | `JWT_SECRET` from a secret store, or the key MageML keeps in `<data folder>/secrets/jwt_secret` backed up with the secrets key |
| The browser terminal is off where not needed | `DISABLE_TERMINAL=1` |

## Who can do what

| Role | Can |
| --- | --- |
| Viewer | Read the project's pipelines, files and runs; never run code |
| Editor | Create, change and delete pipelines, triggers, runs; run code in the editor and terminal |
| Admin | Also manage viewers and editors; approve promotions |
| Owner | Also manage admins and owners |

- **Change the default owner** (`admin@admin.com` / `admin`) before the server is on a
  network, or set `DEFAULT_OWNER_EMAIL` and `DEFAULT_OWNER_PASSWORD` from a secret store.
- **Use the organization's sign-in**: OIDC, LDAP, Okta, Google, Microsoft (the
  authentication docs), so leaving the company ends access.
- **Fine-grained permissions** and custom roles: `REQUIRE_USER_PERMISSIONS=1`, then
  **Settings > Roles** and **Permissions**.
- **Give the least role**: viewers for dashboards, editors for authors, few admins.

## Credentials

- Never in code: profiles use `mage_secret_var()` or `env_var()`; blocks
  `get_secret_value()` (`mageml-connect-data`). Find leaks:
  `grep -rniE "password|secret|token|api_key" --include="*.py" --include="*.yaml" --include="*.sql" .`
- `mage secrets list <project>` shows names, not values; rotate with `mage secrets set`
  (`mageml-maintain-project`).
- Back up the secrets key with the database; without it, secrets can't be read
  (`mageml-backup-and-restore`).
- SQL loaders mask string literals in logged queries (`MAGE_LOG_QUERY_VALUES=on` shows
  them; leave it off).
- `HIDE_ENV_VAR_VALUES` keeps environment values out of notebook output.

## Personal data

Tag columns (`email: [pii]`) so viewers see them masked, and use masked samples for
development: `mageml-sanitize-data`.

## Who did what

The audit log records every create, update and delete through the API: who, what, the
attributes written (secrets hidden, long values as hashes), the outcome and the client's
address. Owners and admins read it in **Settings**, or `GET /api/audit_events`; kept 365
days (`MAGE_AUDIT_LOG_RETENTION_DAYS`). Reads are not recorded.

## Services

Exported services need `MAGE_SERVICE_TOKEN` when reachable from other hosts, and
`MAGE_SERVICE_READ_TOKEN` for read-only clients (`mageml-operate-service`).

## Done when

| Claim | Evidence |
| --- | --- |
| It answers only where intended | From an outside machine the port is closed or reached only through the proxy |
| Sign-in is on, and the default owner is changed | `REQUIRE_USER_AUTHENTICATION` is not `0`, and `admin@admin.com` with `admin` can't sign in |
| Sessions can't be forged | `JWT_SECRET` is set the same on every host, or one host keeps `<data folder>/secrets/jwt_secret` |
| Roles are the least needed | The user list has few owners and admins, and each editor needs to edit |
| No credential is in a file | `git grep -n -i -e password -e token -e secret -e api_key` shows only `mage_secret_var`, `env_var` or cloud secret calls |
| Actions are recorded | The audit log shows who changed what, and someone can read it |

## Gotchas

- **The terminal and the editor run code as the server's user**: anyone who can edit can
  read what that user can, including environment variables. Run the server as a user with
  only what pipelines need.
- **API keys and tokens in scripts** are credentials: keep them in the CI's secret store.
- **An MLflow webhook URL holds an API trigger's token** (`mageml-apis`).

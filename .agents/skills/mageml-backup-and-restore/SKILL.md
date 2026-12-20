---
name: mageml-backup-and-restore
description: Backs up and restores what a project can't rebuild, with the metadata database, secrets key and data folder. Use when setting up backups, before an upgrade or migration, or recovering a lost server.
---

# Back up and restore

Code is in Git. What Git doesn't hold must be backed up, together, from the same moment:

| What | Where | Without it |
| --- | --- | --- |
| Metadata database | `MAGE_DATABASE_CONNECTION_URL`; by default SQLite, `mage-ai.db` in the data folder (`mage config <project>` prints it) | Runs, triggers made in the UI, users, secrets (encrypted), approvals, release logs are gone |
| Secrets key | `secrets/` in the data folder (`MAGE_DATA_DIR`, `~/.mage_data` by default) | Every stored secret is unreadable |
| Session key | `secrets/jwt_secret` in the data folder, when `JWT_SECRET` is not set | Every user is signed out once; a new key is made |
| Block outputs and logs | `<data folder>/<project>/` | Reruns rebuild them; history and comparisons are lost |
| Files pipelines own | DuckDB files, `.mage/` (promotions, release logs) | Whatever only they hold |
| Destinations | Your warehouse and storage | Their own backups, not MageML's |

## Use another skill when

| The task | Skill |
| --- | --- |
| Code, which Git holds | `mageml-version-control` |
| Repair wrong rows in a destination | `mageml-repair-data` |
| Move the metadata database to another engine | `mageml-migrate-database` |
| Before an upgrade | `mageml-migrate`, `mageml-maintain-project` |
| An exported service's own history | `mageml-operate-service` |
| Free space the backups or outputs take | `mageml-free-disk-space` |

## Back up

```bash
DATA=~/.mage_data          # the data folder: `mage config <project>` prints it
BACKUP=/backups/mage       # where backups go: another disk or machine

# PostgreSQL metadata database. pg_dump takes a plain postgresql:// address:
# MAGE_DATABASE_CONNECTION_URL without its "+psycopg2".
pg_dump --format=custom --file="$BACKUP/mage-$(date +%F).dump" \
  "${MAGE_DATABASE_CONNECTION_URL/+psycopg2/}"
# SQLite metadata database, safely while the server runs
sqlite3 "$DATA/<project>/mage-ai.db" ".backup '$BACKUP/mage-ai-$(date +%F).db'"
# The secrets key, with the database backup
cp -R "$DATA/secrets" "$BACKUP/secrets-$(date +%F)"
```

- **The key and the database go together**: a database restored with another key has
  secrets nobody can read. Keep both in an encrypted store; the key is itself a secret.
- **Copying a live SQLite file** with `cp` can catch it mid-write; use `.backup`.
- **Before every upgrade**: a backup of both (`mageml-migrate`).

## Restore

1. Stop the server (and every scheduler replica).
2. Restore the database (`pg_restore --clean --dbname=...`, or put the SQLite file back) and
   the `secrets/` folder in the data folder. A SQLite database goes in
   `<data folder>/<project folder's name>/mage-ai.db`: keep the folder's name.
3. Check out the project's code at the same commit as the backup's moment.
4. Start the server; it migrates the database if the backup is from an older release.
5. `mage doctor`, `mage secrets list <project>`, `mage triggers list <project>`,
   `mage runs list <project>`.

### At another path

The database keeps triggers, secrets and jobs under the project's path. Restored at another
path (a new server, a container mount), the project would see none of them. The server
records where each project lives by its `project_uuid` (`metadata.yaml`), and at start
re-points them when the old path no longer holds the project. Its log says so:

```text
This project moved from /home/me/projects/shop to /srv/shop (project_uuid 9f2c...):
re-pointed 4 trigger(s), 2 secret(s), 0 job(s).
```

Run `mage db repoint <project> --from <old path>` yourself, with the server stopped, when:
- the database is from a release before 0.9.7: the server only warns ("The metadata
  database keeps ... under ..., which does not exist") and changes nothing;
- the old path still holds the project (two copies): the server warns and moves nothing;
- `mage doctor` reports a **Moved project**.

`--dry-run` prints what would move. A trigger the new path made again since (same pipeline
and name, no runs) gives way to the old one, which has the run history; one with runs, or a
secret set under both paths, stops the command with a list.

Only an instance that runs the scheduler re-points: a web server instance (`--instance-type
web_server`) warns and leaves it to the scheduler instance. A scheduler moves nothing while
another live scheduler holds the project's lease, and says so: **every instance that shares
a database must mount the project at the same path**. With Redis (`REDIS_URL`) the lease is
off and that check cannot see the other instances, so the same path is a must there.

## Drill it

A backup never restored is not known to work. On a scratch machine, restore into a temporary
folder and database, start with `DISABLE_AUTO_BROWSER_OPEN=1`, `MAGE_DATA_DIR` and
`MAGE_DATABASE_CONNECTION_URL` pointing at the copies, and run the checks above. Turn
triggers off first (`mage triggers off`) so the drill doesn't run pipelines against
production.

## Done when

| Claim | Evidence |
| --- | --- |
| The database and the key are backed up together | One backup holds the metadata database and `secrets/`, from the same moment |
| The backup can be read | It was restored once to a scratch server (the drill), not only written |
| Secrets survive a restore | On the restored server, `mage secrets list <project>` names them and a block that uses one connects |
| The path is handled | At another path, the server's log says it re-pointed the rows, or `mage doctor` shows no **Moved project** |
| Triggers survive | `mage triggers list <project>` on the restored server shows them, those made in the app included |
| Run history survives | `mage runs list <project>` shows the runs from before the backup, and the backup's last minute did not run twice |
| It runs by itself | The backup is scheduled, and an alert fires when it fails or is older than a day |
| The code matches | The project is checked out at the commit of the backup's moment |

## Gotchas

- **Promotions and exports don't carry secrets or profiles** (`mageml-promote-pipeline`):
  they are not backups.
- **Triggers made in the UI live only in the database**: save them to `triggers.yaml` so
  Git holds them too (`mageml-triggers`).
- **Exported services keep their run history** on their own volume or ledger database:
  back that up apart (`mageml-operate-service`).

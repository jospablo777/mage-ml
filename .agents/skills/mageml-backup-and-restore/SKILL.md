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
| Block outputs and logs | `<data folder>/<project>/` | Reruns rebuild them; history and comparisons are lost |
| Files pipelines own | DuckDB files, `.mage/` (promotions, release logs) | Whatever only they hold |
| Destinations | Your warehouse and storage | Their own backups, not MageML's |

## Back up

```bash
# PostgreSQL metadata database
pg_dump --format=custom --file=mage-$(date +%F).dump "$MAGE_DB_URL"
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
   the `secrets/` folder in the data folder.
3. Check out the project's code at the same commit as the backup's moment.
4. Start the server; it migrates the database if the backup is from an older release.
5. `mage doctor`, `mage secrets list <project>`, `mage triggers list <project>`,
   `mage runs list <project>`.

## Drill it

A backup never restored is not known to work. On a scratch machine, restore into a temporary
folder and database, start with `DISABLE_AUTO_BROWSER_OPEN=1`, `MAGE_DATA_DIR` and
`MAGE_DATABASE_CONNECTION_URL` pointing at the copies, and run the checks above. Turn
triggers off first (`mage triggers off`) so the drill doesn't run pipelines against
production.

## Gotchas

- **Promotions and exports don't carry secrets or profiles** (`mageml-promote-pipeline`):
  they are not backups.
- **Triggers made in the UI live only in the database**: save them to `triggers.yaml` so
  Git holds them too (`mageml-triggers`).
- **Exported services keep their run history** on their own volume or ledger database:
  back that up apart (`mageml-operate-service`).

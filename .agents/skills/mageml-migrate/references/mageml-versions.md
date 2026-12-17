# Upgrade notes, MageML 0.1.0 to 0.9.2

What each release changes for a project that upgrades to it, from its release notes
(`docs-md/development/releases/`). Read every release between yours and the target, in
order. Each release migrates the metadata database when the server starts.

| Release | What to do or know |
| --- | --- |
| 0.1.0 | First MageML release, based on Mage 0.9.79: Python 3.12, pandas 3, Polars 2, pyarrow 26, NumPy 2, SQLAlchemy 2. Dependencies in `pyproject.toml` and `uv.lock`; R packages locked by rv. macOS on Intel is not supported |
| 0.2.0 | Editor stream runs no longer move production's consumer group. Services move from `pipeline_services.yaml` to `services/<name>/`: run `mage service migrate`. Service blocks start from an empty environment. SQL loaders mask string literals in logged queries (`MAGE_LOG_QUERY_VALUES=on` shows them). A block downstream of several children of one dynamic block pairs their items instead of running per combination. The stream engine is the `mageml-engine` wheel |
| 0.3.0 | A Python transformer in an integration pipeline gets up to 10,000 records per call (`records_per_call: 1` keeps one). `mage run` skips disabled blocks and false conditions. A PostgreSQL run history moves to schema version 3. Pages no longer read the session token; scripts keep sending it as a Bearer header |
| 0.4.0 | A Python worker is named by its folder (`python_workers/<name>/`); blocks using the old name still find it. A worker without `.python-version` runs on the closest Python its `requires-python` allows. Consecutive Rust blocks with different connection profiles no longer compile into one chain |
| 0.5.0 | Python 3.12 to 3.14. MageML is on PyPI: `uv add "mage-ml==0.5.0" mageml-engine`. A plain install drops dask and other unused packages. `mageml-singer-python` replaces singer-python (the import is still `singer`) |
| 0.5.1 | Fixes: the first `mage run` of a new project is recorded; a DuckDB SQL block in a schema of its own is found by the blocks after it (`{{ df_1 }}` names the schema) |
| 0.6.0 | Database migration (`block_run.queued_at`). The Python programs of the connectors moved to the engine: install `mage-ml[integrations]`; other Python connectors' libraries are extras of `mage-integrations`. SQLAlchemy stays below 2.1. SQL Server over ODBC needs `mage-ml[mssql-odbc]`; blocks as Kubernetes Jobs need `mage-ml[k8s]` |
| 0.7.0 | Database from 0.6.0 upgrades with its rows (SQL Server and MySQL widen `block_run.status`). Add `.mage/*.lock`, `.mage/reports/`, `.mage/apps/`, `.mage/sharing/` to an existing `.gitignore`. Saves write `.<name>.<random>.writing` for a moment; file watchers can ignore them. The API answers 409 on held or conflicting changes, 507 on a full disk. A relative `DUCKDB_DATABASE` is a file in the project for every language (an old file in the parent folder is used, with a message, until moved). Data apps need `mage-ml[apps]` |
| 0.8.0 | Tables `pipeline_schedule_occurrence` and `scheduler_lease` added. Without `REDIS_URL`, a second scheduler on the same database waits instead of scheduling too (`MAGE_SCHEDULER_LEASE=off` turns that off). `MAGE_SCHEDULER_WAKEUPS=off` keeps the 10-second check. Code outside blocks that relied on `import mage_ai` loading pandas or NumPy must import them itself |
| 0.9.0 | Database unchanged from 0.8.0; one from any release since 0.1.0 upgrades on start. `mage` runs the Rust front end (`MAGE_CLI=python` runs every command in Python). The `services` and `integrations` extras require `mageml-engine` 0.2.6 or later |
| 0.9.2 | From 0.9.0, the database migrates at the first `mage start`, in one transaction. Outside a container, `mage start` binds loopback: set the owner's password, then `--host 0.0.0.0` or `MAGE_LISTEN_ADDRESS`; pages from other origins need `MAGE_ALLOWED_ORIGINS`. PostgreSQL `sslmode=verify-ca` without `sslrootcert` needs `~/.postgresql/root.crt` (use `verify-full` for public authorities); Rust blocks refuse `MYSQL_SSL_MODE` `VERIFY_CA` (use `VERIFY_IDENTITY`). The `apps`, `chroma`, `dbt`, `trino` and `all` extras install meteorjson in place of orjson. Data apps start through MageML's launchers |

## After the upgrade

```bash
mage doctor
mage status <project>
mage agents install <project>          # the skills of the new version
mage golden compare <project> <pipeline>
```

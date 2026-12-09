# Linux campaign

`scripts/linux/campaign.py` runs every suite on a Linux machine, as each release is checked
before it is published: the unit tests, the Rust projects (fmt, clippy, tests), each
integration group with its own services, and the browser tests against a server of their
own. The integration groups are read from `.github/workflows/build_and_test.yml`, so the
campaign runs what CI runs.

```bash
uv run --no-sync python scripts/linux/campaign.py --list
uv run --no-sync python scripts/linux/campaign.py                  # every suite
uv run --no-sync python scripts/linux/campaign.py --steps integration --groups sql,streaming
uv run --no-sync python scripts/linux/campaign.py --steps repeat --repeat 50
```

| Step | What it runs |
| --- | --- |
| `unit` | The unit tests, on up to 8 workers |
| `rust` | `cargo fmt --check`, `clippy -D warnings` and `cargo test` in the engine workspace, the `mage` command, ColumnAtlas and the block SDK |
| `integration` | Each group: its services (`make -C integration_tests up`), its R environment when it has R blocks, its tests, then `down`. The groups run as CI runs them: with the integration job's environment, the release engine with every stream connector where CI gives it (built once), the IBM MQ client copied from the compose image for the streaming group, and the SQL group's two passes (the SQL Server modules Babelfish cannot run are left out, then `integration_tests/mssql` runs again on SQL Server 2022) |
| `browser` | Every Playwright spec, one worker, against a server started for the campaign |
| `production` | Two MageML hosts on one PostgreSQL: the scheduler lease and the run claims (`integration_tests/scheduling`) |
| `repeat` | The tests that failed now and then in CI, again and again until one fails: the editor kernel's specs and the R tests |

Each step writes its output to a log in `campaign-<UTC time>/`, and `report.md` there lists
the steps with their status, minutes and log. It starts by saying which tools are missing
and how much disk is free: the Rust builds take tens of GB, and a full disk fails a link as
`ld: write() failed, errno=28`, which reads like a test failure.

The machine: Linux with Docker, at least 8 cores, 32 GB of memory and 200 GB of free disk,
with uv, Rust, R and rv, and Node. The environment needs the extras of both CI jobs: the
`uv sync` line of the integration job (it adds `db2`, `mssql`, `ibm-mq` and others) and
that of test_backend. The SQL Server comparison of the Python fallback needs FreeTDS's ODBC
driver (`sudo apt install tdsodbc unixodbc`); without it that test is reported as not run.

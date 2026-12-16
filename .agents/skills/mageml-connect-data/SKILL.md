---
name: mageml-connect-data
description: Connects MageML blocks to databases, warehouses and object storage through io_config.yaml profiles, with credentials from MageML secrets, environment variables or a cloud secret manager, and TLS checked as the database's own client does. Use when adding or fixing a connection, a profile or credentials, choosing a profile per environment, or when a block can't reach or authenticate to a database.
---

# Connect blocks to data

Blocks reach outside data through **profiles** in the project's `io_config.yaml`. A profile is
a named set of keys (`POSTGRES_HOST`, `SNOWFLAKE_ACCOUNT`, ...). Python blocks open it with a
`mage_ai.io` class, SQL blocks select it by name, Rust blocks read it from the block's
profile. Each database's keys and options: its skill (`mageml-postgres`, `mageml-snowflake`,
`mageml-object-storage`, ...).

## Write a profile

```yaml
version: 0.1.1
default:
  POSTGRES_HOST: db.internal
  POSTGRES_PORT: 5432
  POSTGRES_DBNAME: shop
  POSTGRES_USER: loader
  POSTGRES_PASSWORD: "{{ mage_secret_var('shop_db_password') }}"
  POSTGRES_SSLMODE: verify-full
  POSTGRES_SSLROOTCERT: /etc/ssl/shop-ca.pem
warehouse:
  SNOWFLAKE_ACCOUNT: acme-eu
  SNOWFLAKE_USER: "{{ env_var('SNOWFLAKE_USER') }}"
  SNOWFLAKE_PASSWORD: "{{ env_var('SNOWFLAKE_PASSWORD') }}"
```

Profiles are top-level keys; `default` is used when none is named. Keep one profile per
system and environment (`shop_dev`, `shop_prod`), not one per block.

## Credentials

Never write a password, token or key in `io_config.yaml` or a block: the file is code and
goes to git. Read them at run time:

| Source | In YAML | Store it with |
| --- | --- | --- |
| MageML secrets (encrypted in the metadata database) | `"{{ mage_secret_var('name') }}"` | `mage secrets set <project> <name>` |
| Environment variables | `"{{ env_var('NAME') }}"` | the deployment's environment |
| AWS Secrets Manager, Azure Key Vault, GCP Secret Manager, IBM Secrets Manager | `"{{ aws_secret_var('name') }}"`, `azure_secret_var`, `gcp_secret_var`, `ibm_secret_var` | the cloud's console or CLI |
| A field of a JSON secret | `"{{ json_value(mage_secret_var('db'), 'password') }}"` | as above |

`mage secrets set` reads the value from standard input or a hidden prompt; don't pass it as
`--value` (it stays in the shell's history):

```bash
printf '%s' "$SHOP_DB_PASSWORD" | mage secrets set <project> shop_db_password
mage secrets list <project>
```

In Python code: `from mage_ai.data_preparation.shared.secrets import get_secret_value`.

## Open a profile from a Python block

```python
from os import path

from mage_ai.io.config import ConfigFileLoader
from mage_ai.io.postgres import Postgres
from mage_ai.settings.repo import get_repo_path

profile = kwargs.get('profile', 'default')
config = ConfigFileLoader(path.join(get_repo_path(), 'io_config.yaml'), profile)
with Postgres.with_config(config) as postgres:
    rows = postgres.load('SELECT 1 AS ok')
```

Take the profile name from a pipeline variable (as above) so one pipeline runs against dev or
prod by its trigger's variables, not by editing code.

## TLS

Ask for a checked connection to anything outside a private network, with the database's own
settings: `POSTGRES_SSLMODE: verify-full` (or `verify-ca` with `POSTGRES_SSLROOTCERT`),
`MYSQL_SSL_MODE: VERIFY_IDENTITY`. MageML follows the database clients' rules:

- PostgreSQL `verify-ca` and `verify-full` check the server against the CA file in
  `POSTGRES_SSLROOTCERT` (a path, or the PEM itself), and only that CA; give it. Without it,
  libpq (Python blocks) reads `~/.postgresql/root.crt` and fails when it is missing.
  `verify-full` also checks the host name; `verify-ca` doesn't.
- MySQL `VERIFY_CA` is refused (the MySQL clients always trust the public authorities, so an
  unchecked name would let any certificate pass); use `VERIFY_IDENTITY`.

## Check a connection

Before building on a profile, prove it with the smallest block: a loader that runs
`SELECT 1` through the profile, run alone with `mage run <project> <pipeline> --block-uuid
<block>`. Read the first error line: authentication, host unreachable, certificate, or
database missing each have one fix.

## Gotchas

- **Profiles resolve at run time, on the machine that runs the block.** An `env_var` set in
  your shell is missing in the server's or a container's environment; a secret set on one
  data folder is missing on another (`mageml-setup-project`).
- **Docker networking**: from inside a container, `localhost` is the container. Use the
  database's service name, or `host.docker.internal` for a database on the host.
- **The metadata database is not a profile.** MageML's own database is set by
  `MAGE_DATABASE_CONNECTION_URL` (`mageml-setup-project`); blocks don't use it.
- **One connection per block.** Open it with `with ... as` so it closes when the block ends;
  a block that keeps connections open across loops exhausts the database's limit.

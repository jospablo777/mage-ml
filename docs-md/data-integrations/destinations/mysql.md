# MySQL

*How to configure MySQL as a destination in MageML to write pipeline data to a MySQL table with optional SSH tunneling and connection parameters.*

![MySQL logo](https://user-images.githubusercontent.com/78053898/198754276-a4524211-aafa-40b2-a95a-1d8f08ba6835.png)

---

## Overview

Use **MySQL** as a destination in MageML to write pipeline data into structured tables within a MySQL database. This integration supports both direct connections and **SSH tunneling** for secure access to remote or private databases.

Each record from the pipeline is inserted as a row in the configured table. MageML supports optional connection customization and SSL settings through connection keyword arguments.

---

## Configuration Parameters

You must provide the following parameters when configuring the MySQL destination:

| Key                 | Description                                                                                                                       | Example Value                                | Required |
|----------------------|-----------------------------------------------------------------------------------------------------------------------------------|------------------------------------------------|----------|
| `database`           | Name of the MySQL database where data will be written.                                                                            | `demo`                                         | ✅        |
| `host`               | Hostname or IP address of the MySQL server.                                                                                       | `mage.abc.us-west-2.rds.amazonaws.com`         | ✅        |
| `port`               | Port number used by MySQL (typically `3306`).                                                                                     | `3306`                                         | ✅        |
| `username`           | Username with permission to access the database and target schema.                                                                | `root`                                         | ✅        |
| `password`           | Password for the MySQL user.                                                                                                       | `abc123...`                                    | ✅        |
| `table`              | Name of the destination table that MageML writes to.                                                                               | `dim_users_v1`                                 | ✅        |
| `connection_method`  | Method used to connect to the MySQL server: `direct` or `ssh_tunnel`.                                                             | `direct` or `ssh_tunnel`                      | ✅        |
| `ssh_host`           | *(Optional)* Host of the bastion or jump server for SSH tunnel access.                                                            | `123.45.67.89`                                 | ❌        |
| `ssh_port`           | *(Optional)* SSH port on the bastion host. Default is `22`.                                                                       | `22`                                           | ❌        |
| `ssh_username`       | *(Optional)* SSH username for authentication.                                                                                     | `username`                                     | ❌        |
| `ssh_password`       | *(Optional)* SSH password. Required if not using a private key.                                                                   | `password`                                     | ❌        |
| `ssh_pkey`           | *(Optional)* Path to or content of the private key file used for SSH authentication.                                              | `/path/to/private/key.pem`                    | ❌        |
| `ssh_pkey_passphrase` | *(Optional)* The private key's passphrase.                                                                                       | `phrase`                                       | ❌        |
| `ssh_host_key`       | *(Optional)* The bastion's host key: its `SHA256:` fingerprint or its public key line.                                            | `SHA256:3W5mTYzK...`                           | ❌        |
| `ssh_known_hosts`    | *(Optional)* A known_hosts file that lists the bastion.                                                                           | `~/.ssh/known_hosts`                           | ❌        |
| `conn_kwargs`        | *(Optional)* Additional [MySQL connection parameters](https://dev.mysql.com/doc/connector-python/en/connector-python-connectargs.html) in dictionary format. | `{"ssl_ca": "CARoot.pem"}`       | ❌        |

---

## Optional Configs

| Key                  | Description                                                                                                                                                       | Example Value |
|------------------------|-------------------------------------------------------------------------------------------------------------------------------------------------------------------|----------------|
| `skip_schema_creation`| If `true`, MageML skips running the `CREATE SCHEMA` command. Useful when the schema already exists. [See related issue](https://github.com/mage-ai/mage-ai/issues/3416) | `true`         |
| `lower_case`           | If `true`, all column names will be forced to lowercase. Default is `true`. The `use_lowercase` key in the generated config template is not read.                                                                                     | `true`         |

---

## How the destination writes

The destination runs on the engine (`mage-service`), installed with
`uv pip install "mage-ml[integrations]"` (Linux x86_64 and aarch64, macOS on Apple
silicon). It writes the tables, columns, types, values and state MageML's Python
program wrote, which it replaced. Measured on 1M rows of 8 columns (MySQL 8.4 in Docker,
Apple silicon):

| | Python program (removed) | Engine |
| --- | --- | --- |
| Into a new table | 20.4 s, 2.48 GB | 4.7 s, 337 MB |
| Again, every row updated by key | 22.4 s, 2.48 GB | 6.9 s, 442 MB |
| A 10-row run | 0.22 s, 74 MB | 0.03 s, 21 MB |

- A number goes into a `DECIMAL` column of a table that exists with every digit it has in
  the stream; before 0.9.3 it was read as a 64-bit float first (15 to 17 significant
  digits), so `1234567890123456.78` was written as `.80` and `9999999999999999.99` was out
  of range for `DECIMAL(18, 2)`. New tables have `DOUBLE` for numbers: the exact type,
  `DECIMAL(65, 30)`, refuses values past 10^35 that a double holds. Make the table first
  for `DECIMAL` columns.
- Each batch (up to `maximum_batch_size_mb`, 100 MB of lines by default) is one
  transaction: it is written whole or not at all, and the state moves on only after it
  commits. A run stopped in the middle of a batch leaves none of its rows; the next run
  writes the batch again. The Python program committed every 10 MB of statements.
- When the server allows `LOAD DATA LOCAL INFILE` (`local_infile` on), rows are streamed
  into it for plain inserts and for upserts into an empty table; an upsert into a table
  with rows loads each key's last record into a temporary table and moves them with one
  `INSERT ... SELECT ... ON DUPLICATE KEY UPDATE`. MySQL turns errors into
  warnings in such a load, so a load with any warning or skipped row is rolled back and
  the batch is written again by `INSERT`: the outcome is always what the Python program's
  statements give. `MAGE_SINGER_MYSQL_LOAD_DATA=off` turns it off.
- Otherwise rows go in multi-row `INSERT` statements built on several threads while MySQL
  runs the previous one; each value is the same SQL expression the Python program writes.
- Batches of one stream running at the same time wait for each other's `CREATE TABLE`
  (a named lock), where they raced before.
- A column the stream now sends as a number (`DOUBLE`, `DECIMAL`) that the table holds as a
  whole-number type stops the sync before it writes a row, with the `ALTER TABLE` that
  changes the column: MySQL rounded the values (9.5 written as 10).
- A column added to the stream's schema while a run is under way is added to the table
  before its rows are written.
- A batch that fails because the connection was lost, the server restarted, or a deadlock
  or lock wait ended its transaction is written again on a new connection, after 1, 2, 4,
  8 and 16 seconds; each retry is a WARNING line with its cause. A value MySQL refuses, a
  duplicate key or a missing privilege fails at once. `MAGE_SINGER_RETRIES` (5) and
  `MAGE_SINGER_RETRY_SECONDS` (1) change how many and how soon.
- Each batch's log line `Export data completed.` says its rows (`records_inserted`) and its
  time (`write_ms`).
- Names are quoted, so a column or table named like a number or keyword works. A session
  with `NO_BACKSLASH_ESCAPES` keeps backslashes as they are.
- `conn_kwargs` takes mysql-connector's arguments: TLS (`ssl_ca`, `ssl_cert`, `ssl_key`,
  `ssl_disabled`, `ssl_verify_cert`, `ssl_verify_identity`), `connection_timeout`,
  `time_zone`, `sql_mode` and `init_command` (run on each connection), a `utf8mb4_*`
  `collation`, `unix_socket`, `auth_plugin` (`mysql_clear_password` allowed; the others
  MySQL negotiates), `raise_on_warnings` (a batch MySQL warns about, such as a cut value,
  fails and is rolled back), `failover` (other servers' `host` and `port`, tried in order
  while one does not answer), and `option_files` with `option_groups` (my.cnf values the
  config leaves out). Arguments that change nothing in what the engine reads and writes are
  taken as they are: `charset` (the connection is UTF-8 and the server converts), pooling,
  buffering, `use_unicode`, `client_flags`, `read_timeout` and `write_timeout` (a dead
  server is noticed by TCP keepalive within a minute and the batch is retried), and the
  like. `raw`, `converter_class`, `dsn`, Kerberos, OCI, OpenID, WebAuthn and FIDO sign-ins
  and multi-factor passwords stop the run with the reason.
- `connection_method: ssh_tunnel` runs on the engine: see
  [Through an SSH bastion](../sources/mysql.md#through-an-ssh-bastion).

A project's own destination module runs as it is. The [MySQL sync
tutorial](../../guides/mysql-rust-sync.md) copies a million rows.

---

## Notes

- For cloud-hosted MySQL (e.g., Amazon RDS, Azure Database for MySQL), ensure proper firewall rules and access control.
- Use `ssh_tunnel` mode when connecting to databases hosted in private networks or VPCs.
- The `conn_kwargs` parameter is useful for enabling SSL/TLS and advanced options (e.g., `ssl_ca`, `ssl_cert`, `connect_timeout`).
- MageML creates the destination table if it does not exist. `skip_schema_creation: true` only skips the `CREATE SCHEMA` command.
- MySQL keeps table and column names to 64 characters and compares column names without
  case. A stream with a longer name, or with two columns that become one after cleaning
  (`Total` and `total`, `a-b` and `a_b`), stops before any table is changed, with an error
  that names each of them: rename them before the destination, in a transformer. Names with
  accents and other letters are kept as they are within the 64 characters.

---

## Related Resources

- [MySQL Documentation](https://dev.mysql.com/doc/)
- [MySQL Connector/Python Connect Arguments](https://dev.mysql.com/doc/connector-python/en/connector-python-connectargs.html)
- [SSH Tunneling Explained](https://www.ssh.com/academy/ssh/tunneling)

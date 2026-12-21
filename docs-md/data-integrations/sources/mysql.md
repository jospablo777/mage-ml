# MySQL

![MySQL](https://user-images.githubusercontent.com/78053898/198753513-4a149790-853a-4dcd-8c93-388f84ef6aeb.png)

<br/>

## Configuration

To set up the MySQL source, provide the following configuration parameters:

| Key                | Description                                                                                                 | Sample Value                           |
| ------------------ | ----------------------------------------------------------------------------------------------------------- | -------------------------------------- |
| `database`         | Name of the database you want to read data from.                                                             | `demo`                                 |
| `host`             | Hostname of your MySQL server.                                                                               | `mage.abc.us-west-2.rds.amazonaws.com` |
| `port`             | Port on which the database is running (typically `3306`).                                                    | `3306`                                 |
| `username`         | Username with permissions to read and write to the specified schema.                                         | `root`                                 |
| `password`         | Password for the user to access the database.                                                                | `abc123...`                            |
| `connection_method`| Method used to connect to MySQL server, either `direct` or `ssh_tunnel`.                                      | `direct` or `ssh_tunnel`               |
| `conn_kwargs`      | (Optional) Extra [connection keyword arguments](https://dev.mysql.com/doc/connector-python/en/connector-python-connectargs.html) in dictionary format. | `{"ssl_ca": "CARoot.pem", "ssl_cert": "certificate.pem", "ssl_key": "key.pem"}` |
| `ssh_host`         | (Optional) Host of the intermediate bastion server.                                                          | `123.45.67.89`                         |
| `ssh_port`         | (Optional) Port of the bastion server. Default is `22`.                                                       | `22`                                   |
| `ssh_username`     | (Optional) Username used to connect to the bastion server.                                                    | `username`                             |
| `ssh_password`     | (Optional) Password for bastion authentication (if using password).                                           | `password`                             |
| `ssh_pkey`         | (Optional) The private key's file, or its text, for bastion authentication (if using a private key).          | `/path/to/private/key`                 |
| `ssh_pkey_passphrase` | (Optional) The private key's passphrase.                                                                   | `phrase`                               |
| `ssh_host_key`     | (Optional) The bastion's host key: its `SHA256:` fingerprint or its public key line.                          | `SHA256:3W5mTYzK...`                   |
| `ssh_known_hosts`  | (Optional) A known_hosts file that lists the bastion.                                                         | `~/.ssh/known_hosts`                   |

<br/>

### Optional Configuration

| Key                | Description                                                                                      | Sample Value |
| ------------------ | ------------------------------------------------------------------------------------------------ | ------------ |
| `batch_fetch_limit` | Number of rows to fetch per batch (defaults to 50,000). Adjust higher if your instance has more memory. | `50000`      |

<br/>

### A tap-mysql config

From 0.7.0 the source also reads singer-io tap-mysql's names for the same settings, so a
config written for the tap works as it is:

| tap-mysql | Read as |
| --- | --- |
| `user` | `username` |
| `filter_dbs` with one database | `database` (the source reads one database; several are refused by name) |
| `session_sqls` | statements run after connecting, as `init_commands` |
| `ssl`, `check_hostname`, `verify_mode` | `sslmode`: off is `disable`; on, `verify-full`, `verify-ca` without `check_hostname`, `require` without `verify_mode` |
| `ssl_ca`, `ssl_cert`, `ssl_key` | the certificate files `sslrootcert`, `sslcert`, `sslkey` |

A MageML name given as well wins.

## How the source reads

The source runs on the engine (`mage-service`), installed with
`uv pip install "mage-ml[integrations]"` (Linux x86_64 and aarch64, macOS on Apple
silicon). Its output is, line for line, what MageML's Python program wrote (but for the
exact-number format of `numeric` and `decimal` columns and the maximum of `bigint unsigned`
columns, below), which it replaced; it is faster and lighter, and it heals. Measured on 1M rows of 8 columns (MySQL
8.4 in Docker, Apple silicon):

| | Python program (removed) | Engine |
| --- | --- | --- |
| 1M rows, `batch_fetch_limit` 50,000 (the default) | 30.2 s, 243 MB | 1.1 s, 22 MB |
| 1M rows, `batch_fetch_limit` 1,000,000 | 9.2 s, 928 MB | 1.1 s, 22 MB |
| 10 rows | 1.48 s, 167 MB | 0.02 s, 20 MB |

- Discovery gives `numeric` and `decimal` columns `"format": "decimal"` beside their
  `number` type: the PostgreSQL destination makes such a column `numeric` in a new table,
  so the copy keeps every digit; other destinations treat it as any number.
- Discovery gives unsigned integer columns `"minimum": 0`, and `bigint unsigned` columns
  `"maximum": 18446744073709551615` too: the PostgreSQL destination makes such a column
  `numeric(20,0)` in a new table, since its values pass `bigint`. A table made before as
  `bigint` takes values up to 9223372036854775807; change its column with `ALTER TABLE ...
  ALTER COLUMN ... TYPE numeric(20,0)` for larger ones.
- A batch's rows are read with one query, streamed as the server sends them, without pages
  or pauses between them, and written into the block's output file directly. Memory stays
  the same whatever `batch_fetch_limit` is.
- When the connection is lost (a failover, a restart, a killed query), it connects again
  after 1, 2, 4, 8 and 16 seconds and continues after the last row it wrote, when the
  stream has key or unique columns to order by; each retry is a WARNING line with its
  cause. `MAGE_SINGER_RETRIES` and `MAGE_SINGER_RETRY_SECONDS` change how many and how
  soon.
- A value it cannot read names its stream, row and column.
- It connects with TLS when the server offers it, as the Python source does.
- Discovery (the streams and their columns), record counts, sample data and connection
  tests run on the engine too, and streams with `auto_add_new_fields` are discovered again
  at the start of each sync, their new columns added and selected. A discovery that fails on something
  that may pass (a deadlock, a lost connection) is tried again like a read. Sample data shows each
  value as the sync writes it (dates and decimals as their text and numbers, JSON columns
  as objects); the Python source's sample failed on `uuid` and `bytea` columns.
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
- The MySQL source reads `FULL_TABLE`, `INCREMENTAL` and `LOG_BASED` streams. The Python
  source failed on `LOG_BASED`: with `MAGE_SINGER_RUNTIME=python` it still does.

The [Rust MySQL sync tutorial](../../guides/mysql-rust-sync.md) compares the two on your
machine.

## Log-based replication

A `LOG_BASED` stream reads the table's changes from MySQL's binary log. The
[MySQL changes tutorial](../../guides/mysql-log-based.md) runs one.

- **The first sync** reads the table, then saves where the binary log ended before the
  read began. A change made while the table was read comes again in the next sync; the
  destination's upsert on the key makes that harmless.
- **Each later sync** reads the binary log from the bookmark up to where the log ended when
  the sync started, then stops: it does not wait for new changes. An insert or an update is
  the new row. A delete is the old row with `_mage_deleted_at` set. An update that changes
  the key is a delete of the old key, then the new row. Changes of other tables, and of a
  table with the same name in another database, are not read.
- **Values** are what a full sync reads for the same row: every type, `TIMESTAMP` in the
  session's `time_zone`, latin1 text as UTF-8, `BINARY(n)` with its trailing zero bytes.
- **The bookmark** is the stream's `lsn`, an integer: the binary log file's number times
  2^32, plus the offset. Each record's `lsn` is where its transaction starts, so a sync cut
  short reads that transaction again. The sync ends with a STATE of where it stopped, which
  also moves past other tables' changes.
- **TRUNCATE, DROP TABLE and RENAME TABLE** of the stream's table are not copied: the
  source block's log says so, and what to do.
- **Speed:** 200,000 changes of an 8-column table read in 0.84 s with 17 MB at most
  (release build, MySQL 8.4 in Docker, Apple silicon); the same rows read as a full table
  take 0.42 s. The log's values go through the text a query sends, so they are exactly a
  full read's.

The server needs `binlog_format=ROW`, `binlog_row_image=FULL` and
`binlog_row_metadata=FULL` (MySQL 8 has the first two by default), and the user the
`REPLICATION SLAVE` and `REPLICATION CLIENT` privileges. Compressed transactions
(`binlog_transaction_compression`) are read whole. A missing setting stops the sync
with what to set.

These stop the sync with the reason:

- A bookmark the server no longer has: its file was purged (MySQL keeps
  `binlog_expire_logs_seconds` of the log), the log was reset, or the bookmark is another
  server's. Delete the stream's state to read the table again.
- A `TIMESTAMP` column with a named session `time_zone` (such as `Europe/Madrid`): the log
  has UTC times, and a named zone's offset changes through the year. Use `UTC` or an
  offset such as `+02:00`.
- Text columns in character sets other than utf8mb4, utf8mb3, ascii, latin1 and binary.
- `binlog_row_value_options=PARTIAL_JSON`, whose JSON updates hold only the change.

The source reads by file and offset, so after a failover to another server, delete the
stream's state.

## Through an SSH bastion

With `connection_method: ssh_tunnel`, the engine signs in to the bastion (`ssh_host`,
`ssh_port`, `ssh_username`) with `ssh_password` or `ssh_pkey`, and every MySQL connection
goes through it: `host` and `port` are MySQL's address as the bastion sees it (a private
name works).

- `ssh_pkey` is the private key's file or its text: OpenSSH or PEM, ed25519, ECDSA or RSA.
  A key with a passphrase takes `ssh_pkey_passphrase`.
- The bastion's host key is checked against `ssh_host_key` (its `SHA256:` fingerprint, or
  its public key line `ssh-ed25519 AAAA...`) or a known_hosts file in `ssh_known_hosts`.
  Without either, any key is taken and the log says which, as `The SSH bastion host:22 has
  the host key SHA256:..., taken unchecked`: copy it into `ssh_host_key` to refuse any
  other.
- The tunnel listens on a free port of 127.0.0.1 only. With `sslmode` checks (`conn_kwargs`
  `ssl_verify_identity`), the certificate is checked against `host`, MySQL's own name.
- Keepalives every 15 seconds hold the tunnel open through long queries. When the bastion
  drops the session, the next connection signs in again, so a sync that loses its
  connection continues as it does without a tunnel.
- A bastion that does not forward (sshd's `AllowTcpForwarding no`), a refused password or
  key, and a changed host key stop the sync with the reason.

The [MySQL through an SSH bastion tutorial](../../guides/mysql-ssh-tunnel.md) sets one up.

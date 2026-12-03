# MSSQL (Microsoft SQL Server)

<br />

## Config

| Key | Description | Sample value
| --- | --- | --- |
| `database` | The database to write to. | `msdb` |
| `host` | Host name of the server. | `172.20.0.2` |
| `port` | Port of the server (1433 by default). | `1433` |
| `schema` | Schema of the table (made when missing). | `dbo` |
| `table` | The table to write (made when missing). | `users` |
| `username` | A SQL Server login. | `guest` |
| `password` | Its password. | `abc123...` |

### Optional Configs

| Key | Description | Sample value
| --- | --- | --- |
| `encrypt` | TLS (true by default); false for a server without TLS, such as Babelfish. | `true` |
| `trust_server_certificate` | Accept the certificate unchecked (true by default). | `false` |

<br />

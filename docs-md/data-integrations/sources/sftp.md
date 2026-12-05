# SFTP

## Configuration

To load files from an SFTP server into your MageML pipelines, provide the following configuration parameters:

| Key                | Description                                                            | Sample Value             |
| ------------------ | ---------------------------------------------------------------------- | ------------------------ |
| `host`             | Hostname or IP address of the SFTP server.                             | `sftp.example.com`        |
| `port`             | Port number for the SFTP server.                                        | `22`                      |
| `username`         | Username to authenticate with the SFTP server.                         | `myuser`                  |
| `password`         | Password for authentication (optional if using private key).           | `mypassword`              |
| `private_key_file` | Path to the private key file for key-based authentication (optional).   | `/home/user/.ssh/id_rsa`  |
| `start_date`       | Files modified after this time are read (until a sync keeps a bookmark). | `2021-01-28`              |
| `tables`           | An array defining table configurations for loading files (required).   | See table config below    |
| `decryption_configs`| Configuration for decrypting GPG-encrypted files (optional). `decryption_config` is read too. A value that is not a mapping stops the sync. | See decryption config below |

<br/>

## Tables Configuration

Define how files are processed and structured into tables:

### Required Parameters

| Key               | Description                                                                                          | Sample Value             |
| ----------------- | ---------------------------------------------------------------------------------------------------- | ------------------------ |
| `table_name`       | Name assigned to the table (stream).                                                                | `customer_orders`         |
| `search_prefix`    | Directory path where the target files are located.                                                  | `/Export/SubFolder`       |
| `search_pattern`   | Regex pattern to match filenames for ingestion.                                                     | `MyExportData.*\\.zip.gpg$`|
| `delimiter`        | Delimiter used to separate fields (default is `,`).                                                 | `,`                       |

### Optional Parameters

| Key                      | Description                                                                                     | Sample Value               |
| ------------------------ | ----------------------------------------------------------------------------------------------- | --------------------------- |
| `key_properties`          | Columns each file must have (else the sync stops). Defaults to the file columns `_sdc_source_file`, `_sdc_source_lineno`, `_sdc_source_last_modified`. | `["id"]`       |
| `date_overrides`          | Columns typed as date-times: values are written in UTC as `2024-01-02T03:04:05.000000Z`, or as they are when they are not dates. | `["ordered_at"]` |
| `encoding`                | Character encoding of the file (default: `utf-8`).                                              | `utf-8`                      |
| `sanitize_header`         | Clean up header names for SQL compatibility (default: `False`).                                 | `True` or `False`            |
| `skip_rows`               | Number of header or metadata rows to skip at the top of the file (default: `0`).                | `0`                          |

<br/>

### A tap-sftp config

From 0.7.0 the source also reads singer-io tap-sftp's `encoding_format`, the files'
encoding for the tables that name none, and `request_timeout`, the seconds a connection
may take. The tap's `user_dir` is read and not used, by the tap as well.

## Decryption Configuration (Optional)

If your files are encrypted with GPG, specify the following:

| Key              | Description                                                             | Sample Value               |
| ---------------- | ----------------------------------------------------------------------- | --------------------------- |
| `SSM_key_name`    | AWS SSM parameter holding the GPG private key (read with the environment's AWS credentials). | `SSM_PARAMETER_KEY_NAME`     |
| `gnupghome`       | GnuPG home the key is imported into (`gpg` must be installed).          | `/home/.gnupg`               |
| `passphrase`      | Passphrase of the private key.                                          | `mysecretpassphrase`         |

<br/>

## What is SFTP?

**SFTP (SSH File Transfer Protocol)** transfers files over an encrypted SSH connection.

<br/>

## How the source reads

The source runs on the engine (`mage-service`), installed with
`uv pip install "mage-ml[integrations]"`. It writes the catalog, records and state that
MageML's Python program (tap-sftp) wrote, which it replaced.

- A table's files are the non-empty ones under `search_prefix`, in its folders too, whose
  path contains a match of `search_pattern`. `.gz` files are gunzipped and `.zip` files
  read member by member; with `decryption_configs`, files are decrypted first.
- Discovery types the columns from the first 1,000 rows of the newest file: integer when
  every value reads as one (`7`, ` 7 `, `1_000`), number when every value reads as a float
  (`1.5`, `1e3`), a date-time for `date_overrides`, text otherwise. Typed columns also take
  text and null. Each stream has `_sdc_source_file`, `_sdc_source_lineno`,
  `_sdc_source_last_modified`, and `_sdc_extra`, the values of a row past its header.
- CSV is read as Python's `csv` module reads it: quoted fields hold delimiters and line
  ends; empty lines are skipped; a short row's missing columns are null.
- Values: a column's types are tried in order, null last, so an empty value is empty text
  where text is allowed; numbers lose their commas (`1,000` is 1000 in an integer column).
- A sync reads the files modified after the stream's `modified_since` bookmark (else
  `start_date`), oldest first, and writes a STATE after each file.
- Memory does not grow with a file's size. Each file downloads to a temporary file in
  `TMPDIR` (decrypted into another), then is read a row at a time, through gzip and zip
  members too.
- Different from the Python program: files are read oldest first (it followed the server's
  listing order, and its bookmark could move back); NaN and infinite numbers are null (it
  failed); GPG files are decrypted (its GnuPG package did not match the code, so it always
  failed); samples are the newest file's first rows (it had none).

The [SFTP files tutorial](../../guides/sftp-files.md) loads new files into PostgreSQL.

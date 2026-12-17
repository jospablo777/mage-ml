# Logging

## Server Logging

The server logger can be configured to adjust the amount of detail that is included in the server logs. This can be helpful for debugging or troubleshooting server issues. You can change the verbosity level of the logger by setting the `SERVER_VERBOSITY` environment variable.

The `SERVER_VERBOSITY` variable accepts the following values: `DEBUG`, `INFO`, `WARNING`, `ERROR` and `CRITICAL`.

## Server logging format

You can customize the format by setting the `SERVER_LOGGING_FORMAT` environment variable. By default it is set as
`SERVER_LOGGING_FORMAT=plaintext`. If it is set to unknown format it will use default value instead.

### Plaintext format

The plaintext logging format will be used by default. Or it can be set explicitly by setting the
`SERVER_LOGGING_FORMAT=plaintext` environment variable.

By default, the server will log messages in the following format:
```
%(levelname)s:%(name)s:%(message)s
```

It can be customized by setting the `SERVER_LOGGING_TEMPLATE` environment variable.
Example:
```
SERVER_LOGGING_TEMPLATE=$'%(asctime)s\t[%(name)25.25s]\t%(levelname)5s: %(message)s'
```

> [!WARNING]
> **Important**
>
> Format string with special characters like `\t`, `\n`, etc. can't be passed through `.env` file as they are getting
> escaped.
>
> To pass such string you can
> 1. Use `export SERVER_LOGGING_TEMPLATE=$'%(asctime)s\t[%(name)25.25s]\t%(levelname)5s: %(message)s'` syntax for local
> python deployment or docker compose with exported env variables
> 2. Use combination of `.env` file and `-e` flag for plain docker deployment (with an image built from the repository, `docker build -t mageml .`)
> `docker run -d --env-file .env -e SERVER_LOGGING_TEMPLATE=$'%(asctime)s\t\t[%(name)25.25s]\t%(levelname)5s: %(message)s' mageml`

### JSON format

To use JSON logging format, set `SERVER_LOGGING_FORMAT=json`.

JSON formatted logs will have the following fields:
```json
{
  "timestamp": "...",
  "level": "...",
  "message": "...",
  "logger": "...",
  "module": "...",
  "function": "...",
  "line_number": "..."
}
```

## Pipelines logging
By default, logs for each pipeline run will be stored in the
`<path_to_project>/pipelines/<pipeline_name>/.logs` folder.

Learn more about logs [here](../design/core-abstractions.md#log).

### Long logs
A block run's log is written in segments of 20 MB (`block.log`, then `block.log.1`,
`block.log.2`, ... for the older ones), all kept until the retention period removes the
run's logs. The logs page loads the newest 5,000 lines of each log (`MAGE_LOG_WINDOW_LINES`)
and shows the lines before them as a row, such as `120,000 earlier lines of load.log`;
clicking it loads the 5,000 lines before, until the first line printed. The search box
searches every line of every segment on the server.

### Set logging level
The default logging level is `INFO`. To customize the logging level for logs of block runs and pipeline runs,
you can set the `level` of `logging_config` in your project's `metadata.yaml` file.

Example logging config to only log errors:
```yaml
logging_config:
  level: ERROR
```

### Set log retention period
To delete old logs in your persistent volume, you can specify the `retention_period` in the `logging_config`. Valid period units
are 'h', 'd', and 'w'.

Example logging config:
```yaml
logging_config:
  retention_period: '15d'
```

Then you can run the command `mage clean-old-logs [project_path]` to clean up old logs.

### Block logging

Blocks and their `@test` functions get a logger as the keyword argument `logger`. In
triggered runs it writes to the block's log file; in `mage run` and the editor it prints
`LEVEL block: message` to the block's output.

```python
@data_loader
def load_data(*args, **kwargs):
    logger = kwargs['logger']

    logger.info('%d rows from %s', 1200, 'orders')
    logger.warning(f'{3} orders without a customer')
    logger.error('the API returned no rows')

    ...
```

Messages take logging's `%` arguments or are formatted beforehand. `print()` also goes to
the block's output.

### Libraries' logs in block logs

To see a library's own logs in the log of the block that uses it, such as the requests
urllib3 makes, list its loggers with their levels in `logging_config.loggers`:

```yaml
logging_config:
  loggers:
    urllib3: DEBUG
    botocore: INFO
```

While a block runs, their records go to its log, prefixed with the logger's name, such as
`[urllib3.connectionpool] Starting new HTTPS connection`, at the listed level even when it
is below the project's `level`. Loggers that are not listed keep their own handling.

## Logging to external destination

### S3

To store logs in S3, you need to set the `logging` config in your project's `metadata.yaml` file.

Example S3 logging config:
```yaml
logging_config:
  type: s3
  level: INFO
  destination_config:
    bucket: <bucket name>
    prefix: <prefix path>
    aws_access_key_id: <(optional) AWS access key ID>
    aws_secret_access_key: <(optional) AWS secret access key>
    endpoint_url: <(optional) custom endpoint url>
```

To authenticate with S3, the credentials need to be configured in one of the following ways:
- Configure credentials in the `logging_config`.
- Configure credentials in environment variables: `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`.
- Authenticate with IAM role. Grant S3 access to the IAM role of the cloud instance.

The `endpoint_url` can be configured to connect to S3 compatible services (e.g. MinIO).

### Google Cloud Storage

To store logs in GCS, you need to set the `logging` config in your project's `metadata.yaml` file.

Example GCS logging config:
```yaml
logging_config:
  type: gcs
  level: INFO
  destination_config:
    path_to_credentials: <(optional) path to gcp credentials json file>
    bucket: <bucket name>
    prefix: <prefix path>
```

---

## Edit pipeline logging

When you’re editing a pipeline (e.g. `/pipelines/[uuid]/edit`), you can execute the code for an
individual block and see the output. Any `print` statements in the block of code is displayed
in the block’s output.

However, you can redirect those `print` statements to output to logs.

To toggle this feature, go to the pipeline settings page (e.g. `/pipelines/[uuid]/settings`)
and check the box labeled
<b>When running a block while editing a pipeline, output the block messages to the logs</b>.

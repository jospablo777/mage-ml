---
name: mageml-ibm-cloud
description: Uses IBM Cloud Object Storage, Event Streams, MQ, Db2, Cloud Databases, Secrets Manager and Code Engine. Use when a pipeline reads or writes IBM Cloud services, or services deploy to Code Engine, IKS or OpenShift.
---

# IBM Cloud

MageML reaches IBM Cloud services through open protocols (S3, Kafka, PostgreSQL) and
handles IBM's differences: IAM tokens, COS's limits on the S3 API, private CAs. Only Db2 and
IBM MQ need drivers: `uv pip install "mage-ml[ibm]"` (or `mage-ml[db2]`, `mage-ml[ibm-mq]`).
Full settings and error codes: `docs-md/integrations/ibm-cloud.md`.

## Use another skill when

| The task | Skill |
| --- | --- |
| Object storage in general: layout, scans, reruns | `mageml-object-storage` |
| Kafka settings beyond Event Streams' connection | `mageml-kafka` |
| PostgreSQL in general | `mageml-postgres` |
| Profiles and secrets on any platform | `mageml-connect-data` |
| Run a pipeline as a service | `mageml-export-service`, `mageml-operate-service` |
| Lock down the server and its secrets | `mageml-secure-project` |

## Credentials

| Credential | Use it for |
| --- | --- |
| Service ID API key (`IBM_CLOUD_API_KEY`) | Servers, CI, anything outside IBM Cloud. Not a personal key: it carries all of that user's access |
| Trusted profile (`IBM_CLOUD_TRUSTED_PROFILE`) | Code Engine, IKS and OpenShift: no key is stored |
| COS HMAC keys | Tools that sign like AWS: DuckDB, Polars, R and Rust blocks, presigned URLs. They never expire: rotate them |

Inside IBM Cloud, set `IBM_CLOUD_IAM_URL=https://private.iam.cloud.ibm.com` and use private
endpoints for every service: traffic stays off the public network and isn't billed as
public bandwidth.

## Cloud Object Storage

One profile serves every language when it has HMAC keys:

```yaml
cos:
  IBM_COS_ENDPOINT: https://s3.private.us-south.cloud-object-storage.appdomain.cloud
  IBM_COS_HMAC_ACCESS_KEY_ID: "{{ env_var('COS_HMAC_ID') }}"
  IBM_COS_HMAC_SECRET_ACCESS_KEY: "{{ env_var('COS_HMAC_SECRET') }}"
```

| Where | How | Credentials |
| --- | --- | --- |
| Python blocks | `IBMCloudObjectStorage.with_config(...)`: `.load(bucket, key)`, `.export(df, bucket, key)` | HMAC, API key or trusted profile |
| R blocks | `read_s3(uri, profile = "cos")`, `write_s3()`, `s3_filesystem("cos")` | HMAC |
| Rust blocks | `Storage::connect()?`, with `data_provider_profile: cos` in the block's configuration (`mageml-rust-blocks`) | HMAC |
| Polars scans | `storage_options` below | HMAC |
| DuckDB SQL | `SET s3_endpoint` below | HMAC from the environment |
| Block outputs and logs | `remote_variables_dir: s3://...` and `AWS_ENDPOINT_URL_S3` | Any |
| MLflow artifacts | `cos://<bucket>/<path>` (`mageml-track-experiments`) | Any |

A profile with only an API key fails in R and Rust blocks with a message naming the HMAC
keys: S3 clients outside Python can't send IAM tokens.

```python
import datetime as dt

import polars as pl

from mage_ai.data_preparation.shared.secrets import get_secret_value


@data_loader
def load_events(**kwargs):
    """The run's day of events from COS, only the columns used."""
    return (
        pl.scan_parquet(
            's3://lake/events/**/*.parquet',
            hive_partitioning=True,
            storage_options={
                'aws_endpoint_url': 'https://s3.private.us-south.cloud-object-storage.appdomain.cloud',
                'aws_access_key_id': get_secret_value('cos_hmac_id'),
                'aws_secret_access_key': get_secret_value('cos_hmac_secret'),
                'aws_region': 'us-east-1',
            },
        )
        .filter(pl.col('day') == dt.date.fromisoformat(kwargs['day']))
        .select('event_id', 'user_id', 'day')
        .collect()
    )
```

```sql
-- A raw DuckDB block; AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY hold the HMAC keys.
SET s3_endpoint = 's3.private.us-south.cloud-object-storage.appdomain.cloud';
SET s3_url_style = 'path';
SELECT day, count(*) AS events
FROM read_parquet('s3://lake/events/*/*.parquet', hive_partitioning = true)
GROUP BY day;
```

- **boto3 1.36 and later send CRC checksums COS refuses** (`MissingContentLength`).
  MageML's clients turn them off; in your own boto3 clients set
  `request_checksum_calculation='when_required'` in the botocore `Config`.
- **Don't replace `boto3` with `ibm_boto3`** in `sys.modules`: it breaks every AWS client in
  the process. MageML adds IAM tokens to plain boto3 for COS endpoints only.
- Bucket locations are storage classes (`us-south-standard`, `eu-de-smart`); create
  buckets in the console or Terraform. Archive objects must be restored before a read.

## Event Streams (Kafka)

Streaming sources and sinks take the service key JSON as one setting:

```yaml
connector_type: kafka
event_streams_credentials: "{{ env_var('EVENT_STREAMS_CREDENTIALS') }}"
topic: orders
consumer_group: orders-clean
```

`ibmcloud resource service-key <key> --output JSON | jq -c '.[0].credentials'` gives the
value. Plans limit topics, partitions and throughput per partition: scale a stream by
partitions, up to one instance per partition. Lag, offsets and dead letters: `mageml-kafka`,
`mageml-operate-stream`.

## IBM MQ

`connector_type: ibm_mq` reads and writes queues under syncpoint: a batch is committed
only after every sink took it, so a crash leaves it on the queue. MageML needs the IBM MQ
client installed; exported services download it, for Linux x86-64 only, so build their
images with `--platform linux/amd64`. Set the queue's `BOTHRESH` and `BOQNAME`, or give the
stream a dead-letter sink, for messages that keep failing.

## Db2

```yaml
db2:
  DB2_HOST: 1a2b3c.databases.appdomain.cloud
  DB2_PORT: 30376
  DB2_DATABASE: bludb
  DB2_USER: "{{ env_var('DB2_USER') }}"
  DB2_PASSWORD: "{{ env_var('DB2_PASSWORD') }}"
  DB2_SCHEMA: ANALYTICS
  DB2_SSL: true
```

- IBM builds no Db2 driver for Linux arm64: images that use Db2 run as `linux/amd64`.
- Unquoted names fold to upper case; loaded columns come back lower case.
- Upserts are `MERGE`; the key columns are created `NOT NULL`.
- `SQL0911N` (deadlock, lock timeout): parallel blocks writing one table. Run them in order.

## Cloud Databases for PostgreSQL

Pass the service credential's `certificate_base64` as it is and verify the name:

```yaml
icd_postgres:
  POSTGRES_HOST: 1a2b3c.databases.appdomain.cloud
  POSTGRES_PORT: 31234
  POSTGRES_DBNAME: ibmclouddb
  POSTGRES_USER: "{{ env_var('PG_USER') }}"
  POSTGRES_PASSWORD: "{{ env_var('PG_PASSWORD') }}"
  POSTGRES_SSLMODE: verify-full
  POSTGRES_SSLROOTCERT: "{{ env_var('PG_CA_BASE64') }}"
```

Connections are limited by plan: lower block concurrency or use PgBouncer
(`mageml-postgres`). Create a user per application instead of the admin user.

## Secrets Manager

```yaml
POSTGRES_PASSWORD: "{{ ibm_secret_var('<secret id>') }}"
POSTGRES_USER: "{{ ibm_secret_var('<secret id>', 'username') }}"
```

MageML reads `IBM_SECRETS_MANAGER_URL` and signs in with the API key or trusted profile;
values are cached five minutes. Exported services fetch the same secrets at start-up. Give
the identity **SecretsReader** on the secret group only.

## Run on IBM Cloud

`mage export service` writes, next to each service (`mageml-export-service`):

| File | Deploys to |
| --- | --- |
| `deploy/ibm/code-engine.sh` | Code Engine: builds the image and deploys it |
| `.tekton/` | Continuous Delivery: build, push to Container Registry, deploy by digest |
| `deploy/kubernetes.yaml` | IKS and OpenShift |

Set `MAGE_SERVICE_LOG_FORMAT=json` for IBM Cloud Logs. On IKS and OpenShift the monitoring
agent scrapes `/metrics` through the manifest's annotations (`mageml-operate-service`). The
MageML server itself runs on IKS or OpenShift as on any Kubernetes (`mageml-run-server`).

## Done when

| Claim | Evidence |
| --- | --- |
| Each service connects | A smallest block per service passes: one object read from COS, one message through Event Streams, `SELECT 1` on Db2 or PostgreSQL |
| Every language reads COS | Python, R and Rust blocks that use the profile each read the same object |
| No key is in a file | API keys and HMAC keys come from Secrets Manager, Code Engine secrets or `env_var` |
| Identities are narrow | Each workload has its own service ID, scoped to its bucket or resource |
| It runs where it will run | The same pipeline passes on Code Engine or the cluster, not only on this machine |

## Gotchas

- **One identity per workload** with the fewest roles, scoped to a bucket or resource
  group; trusted profiles where the platform has them.
- **Same region** for MageML, its databases and buckets: cross-region traffic is slower and
  billed.
- **Keys in Secrets Manager or Code Engine secrets**, referenced with `env_var()` or
  `ibm_secret_var()`, never written in `io_config.yaml`.

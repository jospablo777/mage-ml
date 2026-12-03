# Kinesis

## Config

```yaml
connector_type: kinesis
stream_name: stream_name
partition_key: key
```

- **partition_key**: A partition key is used to group data by shard within a stream. Kinesis Data Streams segregates the data records belonging to a stream into multiple shards. It uses the partition key that is associated with each data record to determine which shard a given data record belongs to.

## Authentication

Here are the options to authenticate with the AWS Kinesis.
1. Add the following keys and values to your environment variables
  * `AWS_ACCESS_KEY_ID`
  * `AWS_SECRET_ACCESS_KEY`
  * `AWS_REGION`
2. If you deploy MageML on AWS ECS cluster, you can use ECS execution task role to authenticate.
   You can grant the ECS task permissions to access other AWS services by attaching IAM policies
   to this ECS task execution role.

If you get the `botocore.exceptions.NoRegionError` error, try setting the `AWS_DEFAULT_REGION`
environment variable.

Records are written with PutRecords in calls of at most 500 records and 5 MiB, Kinesis'
limits, and records a call refuses (a throttled shard) are sent again until they are in.
Every record has the configured `partition_key`, so one stream's records go to one shard.

## On the engine

Triggered runs, the editor, and [exported services](../../../production/stream-services.md) run this
sink in the Rust engine. It reads the same environment: `AWS_ACCESS_KEY_ID` and the rest of
the AWS credential chain (web identity, ECS and instance roles), `AWS_REGION` (or
`AWS_DEFAULT_REGION`), and `AWS_ENDPOINT_URL_KINESIS` for an emulator or a VPC endpoint.
The settings also take `region` and `endpoint_url`. A batch is confirmed once every record
is in; a refusal that lasts 2 minutes fails the batch, which is written again.

# Kinesis

## Config

```yaml
connector_type: kinesis
stream_name: stream_name
batch_size: 100
```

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

## On the engine

Triggered runs, the editor, and [exported services](../../../production/stream-services.md) read the
stream in the Rust engine, with the same environment (`AWS_ACCESS_KEY_ID` and the AWS
credential chain, `AWS_REGION`, `AWS_ENDPOINT_URL_KINESIS`; the settings also take `region`
and `endpoint_url`). `batch_size` is the records one GetRecords call takes.

- Each shard's last sequence number every sink took is saved in the stream's state; a
  restart reads each shard after it. The first start reads from the latest records, as
  MageML's Python source does.
- The shard list is read again every 30 seconds. After a reshard, a child shard is read
  once its parents are read to their end, from its first record, so records of a partition
  key stay in order and none are lost. The Python source read the shards it found at its
  start only.
- Delivery is at least once: records a sink took before a stop can be read again.
- One service instance reads a stream.

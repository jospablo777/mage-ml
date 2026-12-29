# Copy a DynamoDB table, then its changes

*Copy a DynamoDB table into PostgreSQL with a LOG_BASED stream, then copy only its changes from the table's DynamoDB stream: updates, deletes and new items.*

You copy a DynamoDB table into PostgreSQL with a `LOG_BASED` stream. The first run scans
the table. Later runs read the table's DynamoDB stream instead of scanning: changed items
are updated by their key, and deleted items are marked. It takes about ten minutes, with
DynamoDB Local in place of AWS.

## Before you start

- MageML with the integrations: `uv pip install "mage-ml[integrations]"`. It installs the
  engine (`mage-service`, Linux x86_64 and aarch64, macOS on Apple silicon), which runs the
  DynamoDB source and the PostgreSQL destination.
- Docker, for DynamoDB Local and PostgreSQL.
- `boto3`, to fill the table: `uv pip install boto3`.

## 1. Start the servers and fill a table with a stream

```bash
docker run -d --name dynamodb -p 8000:8000 amazon/dynamodb-local:3.1.0 \
  -jar DynamoDBLocal.jar -inMemory -sharedDb
docker run -d --name postgres -p 5432:5432 -e POSTGRES_PASSWORD=postgres postgres:17
python - <<'EOF'
import boto3

dynamodb = boto3.client('dynamodb', endpoint_url='http://127.0.0.1:8000', region_name='us-west-2',
                        aws_access_key_id='local', aws_secret_access_key='local')
dynamodb.create_table(
    TableName='orders', BillingMode='PAY_PER_REQUEST',
    KeySchema=[{'AttributeName': 'order_id', 'KeyType': 'HASH'}],
    AttributeDefinitions=[{'AttributeName': 'order_id', 'AttributeType': 'S'}],
    StreamSpecification={'StreamEnabled': True, 'StreamViewType': 'NEW_AND_OLD_IMAGES'})
for i in range(100):
    dynamodb.put_item(TableName='orders', Item={
        'order_id': {'S': f'o-{i:03d}'}, 'status': {'S': 'placed'}, 'total': {'N': f'{i}.50'}})
EOF
```

The table's DynamoDB stream keeps each change for 24 hours. Its view must hold the new
item: `NEW_AND_OLD_IMAGES` or `NEW_IMAGE`. On AWS, turn it on in the table's **Exports and
streams** tab.

## 2. Build the pipeline

Start MageML (`mage start dynamodb_changes`), then follow
[How to build a data integration pipeline](data-integration-pipeline.md):

1. **New pipeline** → **Data integration**.
2. Source **Amazon DynamoDB**:

   ```yaml
   aws_region: us-west-2
   aws_access_key_id: local
   aws_secret_access_key: local
   aws_endpoint: http://127.0.0.1:8000
   ```

   Select the stream `orders` and choose **LOG_BASED** as its replication method.
3. Destination **PostgreSQL**, writing the table `orders` of the schema `public`:

   ```yaml
   database: postgres
   host: 127.0.0.1
   port: 5432
   username: postgres
   password: postgres
   schema: public
   table: orders
   ```

## 3. Run it: the table

Run the pipeline once (**Run@once** in its triggers). The first run scans the table and
bookmarks its stream: `public.orders` has the 100 orders.

## 4. Change orders, run it again: the changes

```bash
python - <<'EOF'
import boto3

dynamodb = boto3.client('dynamodb', endpoint_url='http://127.0.0.1:8000', region_name='us-west-2',
                        aws_access_key_id='local', aws_secret_access_key='local')
dynamodb.update_item(TableName='orders', Key={'order_id': {'S': 'o-007'}},
                     UpdateExpression='SET #s = :s', ExpressionAttributeNames={'#s': 'status'},
                     ExpressionAttributeValues={':s': {'S': 'shipped'}})
dynamodb.delete_item(TableName='orders', Key={'order_id': {'S': 'o-008'}})
dynamodb.put_item(TableName='orders', Item={
    'order_id': {'S': 'o-100'}, 'status': {'S': 'placed'}, 'total': {'N': '100.50'}})
EOF
```

Run the pipeline again. It reads the stream, not the table. This first read of the stream
starts at its oldest change, so the 100 orders written before the scan come again and are
updated in place; from now on each run reads only what changed since the last one.

## 5. Check the table

```bash
docker exec postgres psql -U postgres -c "
  SELECT order_id, status, _mage_deleted_at IS NOT NULL AS deleted
  FROM public.orders WHERE order_id IN ('o-007', 'o-008', 'o-100') ORDER BY order_id"
```

`o-007` is `shipped`. `o-008` is marked `deleted`, its values kept. `o-100` is new. The
table has 101 rows, each order once.

## Clean up

```bash
docker rm -f dynamodb postgres
```

## Next

- [Amazon DynamoDB source: log-based replication](../data-integrations/sources/dynamodb.md#log-based-replication):
  the bookmark, shards, what is refused.
- [Copy a DynamoDB table into PostgreSQL](dynamodb-to-postgres.md) with full scans.

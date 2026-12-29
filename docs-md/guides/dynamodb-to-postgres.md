# Copy a DynamoDB table into PostgreSQL

*Copy a DynamoDB table into PostgreSQL with a data integration pipeline, nested attributes as JSON, then update the rows that changed.*

You copy a DynamoDB table of orders into a PostgreSQL table, its nested list of items as an
array of JSON values. Then you change an order and add new ones: the next run updates the changed row by its
key and adds the new rows. It takes about ten minutes, with DynamoDB Local in place of AWS.

## Before you start

- MageML with the integrations: `uv pip install "mage-ml[integrations]"`. It installs the
  engine (`mage-service`, Linux x86_64 and aarch64, macOS on Apple silicon), which runs the
  DynamoDB source and the PostgreSQL destination.
- Docker, for DynamoDB Local and PostgreSQL.
- `boto3`, to fill the table: `uv pip install boto3`.

## 1. Start the servers and fill a table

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
    AttributeDefinitions=[{'AttributeName': 'order_id', 'AttributeType': 'S'}])
for i in range(1000):
    dynamodb.put_item(TableName='orders', Item={
        'order_id': {'S': f'o-{i:05d}'}, 'customer': {'S': f'c{i % 50}'},
        'total': {'N': f'{i % 500}.75'}, 'status': {'S': 'placed'},
        'items': {'L': [{'M': {'sku': {'S': f's{i % 7}'}, 'quantity': {'N': '2'}}}]}})
EOF
```

## 2. Build the pipeline

Start MageML (`mage start dynamodb_demo`), then follow
[How to build a data integration pipeline](data-integration-pipeline.md):

1. **New pipeline** → **Data integration**.
2. Source **Amazon DynamoDB**, with this configuration, then select the stream `orders`:

   ```yaml
   aws_region: us-west-2
   aws_access_key_id: local
   aws_secret_access_key: local
   aws_endpoint: http://127.0.0.1:8000
   ```

   On AWS, leave out `aws_endpoint`, and the keys too when MageML runs with a role.
   Discovery reads the first items: `order_id` text (the key), `customer` and `status`
   text, `total` number, `items` an array of objects.

3. In the stream's settings, set the unique constraint to `order_id` and the conflict
   method to **UPDATE**.
4. Destination **PostgreSQL**, writing the table `orders` of the schema `public`:

   ```yaml
   database: postgres
   host: 127.0.0.1
   port: 5432
   username: postgres
   password: postgres
   schema: public
   table: orders
   ```

## 3. Run it

Run the pipeline once (**Run@once** in its triggers). It copies the 1,000 orders.

## 4. Change an order, add new ones, run again

```bash
python - <<'EOF'
import boto3

dynamodb = boto3.client('dynamodb', endpoint_url='http://127.0.0.1:8000', region_name='us-west-2',
                        aws_access_key_id='local', aws_secret_access_key='local')
dynamodb.update_item(TableName='orders', Key={'order_id': {'S': 'o-00007'}},
                     UpdateExpression='SET #s = :s', ExpressionAttributeNames={'#s': 'status'},
                     ExpressionAttributeValues={':s': {'S': 'shipped'}})
for i in range(1000, 1050):
    dynamodb.put_item(TableName='orders', Item={
        'order_id': {'S': f'o-{i:05d}'}, 'customer': {'S': f'c{i % 50}'},
        'total': {'N': f'{i % 500}.75'}, 'status': {'S': 'placed'},
        'items': {'L': [{'M': {'sku': {'S': f's{i % 7}'}, 'quantity': {'N': '2'}}}]}})
EOF
```

Run the pipeline again. The source reads the whole table (DynamoDB has no change time to
read after); the destination updates `o-00007` by its key and adds the 50 new orders.

## 5. Check the table

```bash
docker exec postgres psql -U postgres -c "
  SELECT COUNT(*), COUNT(DISTINCT order_id),
         COUNT(*) FILTER (WHERE status = 'shipped'),
         MAX(items[1] ->> 'sku')
  FROM public.orders"
```

1,050 rows, each order once, one shipped. `items`, a list of maps in every item read, is
a `JSONB[]` column: `items[1]` is the first item.

## Clean up

```bash
docker rm -f dynamodb postgres
```

## Next

- [Amazon DynamoDB source](../data-integrations/sources/dynamodb.md): settings, types, retries.
- [PostgreSQL destination](../data-integrations/destinations/postgresql.md).

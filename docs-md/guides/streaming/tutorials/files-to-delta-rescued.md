# Files to Delta Lake, keeping bad values

*Land CSV files into a Delta Lake table with a stream, and keep the values the table refuses and the columns it does not have in a rescued-data column instead of failing.*

You build a stream that reads CSV files of orders as they land in a folder and writes them
into a Delta Lake table. One file has an amount written with a comma and a column the
table does not have. Instead of failing on that file again and again, the stream writes
the row, with the amount null, and keeps what did not fit in a `_rescued_data` column you
can query. It takes about ten minutes.

## Before you start

- MageML and the stream engine: `uv pip install "mage-ml[services]"`.
- `deltalake`, to read the table at the end: `uv pip install deltalake`.

## 1. Make the project and the folders

```bash
mage init lake_demo
cd lake_demo
mkdir landing lake
export LANDING_URL="file://$PWD/landing" LAKE_URL="file://$PWD/lake"
mage start .
```

## 2. Write the pipeline

Create a **Streaming** pipeline named `landed_orders` and add two blocks, both **YAML**.

A data loader, `landing`, reads each CSV file under `LANDING_URL` once:

```yaml
connector_type: object_storage
url: "{{ env_var('LANDING_URL') }}"
pattern: "*.csv"
format: csv
settle_seconds: 1
poll_seconds: 1
file_column: _file
```

A data exporter, `orders`, after `landing`, writes the rows into a Delta table it creates
from the first file, with `amount` as an exact decimal and `_rescued_data` for what does
not fit:

```yaml
connector_type: delta
table: "{{ env_var('LAKE_URL') }}/orders"
create_table: true
columns:
  order_id: long
  amount: decimal(10, 2)
rescued_data_column: _rescued_data
```

## 3. Land a file and start the stream

```bash
printf 'order_id,amount\n1,12.50\n2,7.25\n' > landing/orders-1.csv
```

Open the **Run** tab of `landed_orders` and press **Start on the local engine**. The sink
makes the table from this file: `order_id`, `amount`, `_file` and `_rescued_data`.

## 4. Land a file the table does not expect

```bash
printf 'order_id,amount,note\n3,"12,5",late\n4,3.00,\n' > landing/orders-2.csv
```

It has `12,5`, which is no decimal, and a `note` column the table was not made with.
Within a few seconds its rows are in the table. Read it:

```python
from deltalake import DeltaTable

orders = DeltaTable('lake/orders').to_pandas().sort_values('order_id')
print(orders[['order_id', 'amount', '_rescued_data']].fillna('-').to_string(index=False))
```

```text
 order_id amount                   _rescued_data
        1  12.50                               -
        2   7.25                               -
        3      - {"amount":"12,5","note":"late"}
        4   3.00                               -
```

Order 3 is in the table with its amount null, and `_rescued_data` holds the amount as the
file had it and the `note` the table has no column for. Order 4's empty note is not
rescued: there was nothing in it. Find the rows to fix with
`SELECT * FROM orders WHERE _rescued_data IS NOT NULL` in any engine that reads Delta.

## What happened

- The sink decoded each batch into the table's columns. When the batch did not fit, it
  checked each row, then each value, with the same decoder, and moved what it refused into
  `_rescued_data`. A batch that fits costs nothing more.
- Without `rescued_data_column`, the second file's batch fails, is written again and fails
  again, and the stream stays on that file; the `note` field is dropped without a trace.

The same setting works on the [Iceberg sink](../destinations/iceberg.md#rescued-data);
[Delta Lake sink](../destinations/delta.md#rescued-data) has the details.

## Clean up

Stop the run in the **Run** tab and remove `lake_demo`.

# SQL Server in Rust blocks and Polars

*Read a SQL Server table into typed columns in a Rust block, total it exactly, write the totals back by bulk load, and read them in Python as Polars, with no ODBC driver.*

You load orders from SQL Server in a Rust block, total each customer's amounts exactly
(decimals stay decimals), write the totals back to SQL Server, and read them in a Python
block as a Polars DataFrame. No block needs an ODBC driver: they all use MageML's Rust
client for SQL Server's protocol. The server here is Babelfish for PostgreSQL, which speaks
that protocol; a SQL Server of your own works the same. It takes about fifteen minutes, most
of it the first build of the Rust blocks.

## Before you start

- MageML with the SQL Server extra: `uv pip install "mage-ml[mssql]"`. It brings pymssql,
  used here to fill the table.
- Rust for the Rust blocks: see [Rust setup](blocks/rust-setup.md).
- Docker.

## 1. Start the server and fill a table

```bash
docker run -d --name sqlserver -p 1433:1433 jonathanpotts/babelfishpg:BABEL_5_4_0__PG_17_7
sleep 20
python - <<'PY'
import pymssql

connection = pymssql.connect(server='127.0.0.1', port='1433', user='babelfish_user',
                             password='12345678', database='master', autocommit=True)
cursor = connection.cursor()
cursor.execute('''CREATE TABLE dbo.orders (id BIGINT PRIMARY KEY, customer NVARCHAR(50),
    amount DECIMAL(10, 2), ordered_at DATETIME2(6))''')
cursor.executemany('INSERT INTO dbo.orders VALUES (%d, %s, %s, %s)', [
    (i, f'c{i % 50}', f'{i * 1.25:.2f}', f'2026-01-01T{i // 60 % 24:02d}:{i % 60:02d}:00')
    for i in range(1, 1001)])
PY
```

## 2. Point the default profile at it

Start MageML (`mage start sqlserver_rust`) and put these settings under `default:` in the
project's `io_config.yaml`:

```yaml
default:
  MSSQL_DATABASE: master
  MSSQL_DRIVER: pymssql
  MSSQL_HOST: 127.0.0.1
  MSSQL_PORT: 1433
  MSSQL_USER: babelfish_user
  MSSQL_PASSWORD: "12345678"
  MSSQL_SCHEMA: dbo
```

`MSSQL_DRIVER: pymssql` connects Python's default loads through FreeTDS, and the Rust
client then encrypts only when the server offers TLS, which this container does not. For a
SQL Server of your own, leave `MSSQL_DRIVER` out: the Rust client encrypts, as the Python
client's ODBC connection does.

## 3. Build the pipeline

Create a **Standard (batch)** pipeline and add these blocks, each with **Rust** as its
language. A block that uses `mage::mssql` turns on the crate's SQL Server feature itself,
so the first run compiles the client.

A data loader, `load_orders`, reads the table. `amount` arrives as an exact
`Decimal(38, 2)` and `ordered_at` as a naive datetime:

```rust
use mage::mssql::MsSql;
use mage::prelude::*;

fn load_data() -> Result<DataFrame> {
    MsSql::connect()?.query("SELECT id, customer, amount, ordered_at FROM dbo.orders")
}

fn test_every_order(output: &DataFrame) -> Result<()> {
    ensure!(output.height() == 1000, "expected 1,000 orders, got {}", output.height());
    Ok(())
}
```

A transformer, `customer_totals`, totals each customer's orders. The sum of decimals is a
decimal, so no cent is lost to floating point:

```rust
use mage::prelude::*;

fn transform(orders: DataFrame) -> Result<DataFrame> {
    Ok(orders
        .lazy()
        .group_by([col("customer")])
        .agg([
            len().cast(DataType::Int32).alias("orders"),
            col("amount").sum().alias("total"),
            col("ordered_at").max().alias("last_order"),
        ])
        .sort(["customer"], Default::default())
        .collect()?)
}
```

A data exporter, `export_totals`, writes them to `dbo.customer_totals` by bulk load,
replacing the table on each run:

```rust
use mage::mssql::{MsSql, WritePolicy};
use mage::prelude::*;

fn export_data(totals: DataFrame) -> Result<()> {
    let written = MsSql::connect()?.write(&totals, "customer_totals", WritePolicy::Replace)?;
    println!("Wrote {written} customer totals.");
    Ok(())
}
```

## 4. Run it and read the totals in Python

Run the pipeline once (**Run@once** in its triggers). Then add a Python data loader,
`check_totals`, outside the pipeline's chain, that reads the table back as Polars:

```python
from os import path

from mage_ai.io.config import ConfigFileLoader
from mage_ai.io.mssql import MSSQL
from mage_ai.settings.repo import get_repo_path

if 'data_loader' not in globals():
    from mage_ai.data_preparation.decorators import data_loader

@data_loader
def check_totals(*args, **kwargs):
    config = ConfigFileLoader(path.join(get_repo_path(), 'io_config.yaml'), 'default')
    with MSSQL.with_config(config) as loader:
        totals = loader.load('SELECT * FROM dbo.customer_totals ORDER BY customer',
                             polars=True)
    print(totals.schema)
    print(totals.head(3))
    return totals
```

It shows 50 customers, each with 20 orders, and the totals as decimals:

```text
Schema({'customer': String, 'orders': Int32, 'total': Decimal(precision=38, scale=2), 'last_order': Datetime(time_unit='us', time_zone=None)})
shape: (3, 4)
┌──────────┬────────┬───────────────┬─────────────────────┐
│ customer ┆ orders ┆ total         ┆ last_order          │
│ ---      ┆ ---    ┆ ---           ┆ ---                 │
│ str      ┆ i32    ┆ decimal[38,2] ┆ datetime[μs]        │
╞══════════╪════════╪═══════════════╪═════════════════════╡
│ c0       ┆ 20     ┆ 13125.00      ┆ 2026-01-01 16:40:00 │
│ c1       ┆ 20     ┆ 11900.00      ┆ 2026-01-01 15:51:00 │
│ c10      ┆ 20     ┆ 12125.00      ┆ 2026-01-01 16:00:00 │
└──────────┴────────┴───────────────┴─────────────────────┘
```

The sum of all totals is 625,625.00, the sum of the 1,000 amounts.

## What happened

- The loader read the rows over TDS into typed columns: `bigint` as Int64, `decimal(10, 2)`
  as `Decimal(38, 2)`, `datetime2` as a datetime.
- The exporter created `dbo.customer_totals` from the frame's types (`NVARCHAR(MAX)`,
  `INT`, `DECIMAL(38, 2)`, `DATETIME2(6)`) and sent the rows by bulk load. On Babelfish, a
  table with decimal columns gets `INSERT` statements instead, because Babelfish misreads
  bulk-loaded decimals; SQL Server takes them by bulk load.
- `MSSQL.load(..., polars=True)` read through the same Rust client, so the Python block got
  the same types without pymssql or an ODBC driver.

[Rust blocks](blocks/rust-blocks.md#sql-server) lists every type and setting of
`mage::mssql`, and [SQL Server](../integrations/databases/MicrosoftSQLServer.md) the Python
client's.

## Clean up

```bash
docker rm -f sqlserver
```

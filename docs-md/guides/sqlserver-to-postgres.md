# Copy a SQL Server table into PostgreSQL

*Copy a SQL Server table into PostgreSQL with a data integration pipeline, then only the rows changed since the last run.*

You copy a SQL Server table of orders into PostgreSQL, then change two orders and run again:
the second run reads only the rows changed since the first, by their `updated_at`, and
updates them by key. It takes about ten minutes. The server here is Babelfish for
PostgreSQL, which speaks SQL Server's protocol; a SQL Server of your own works the same with
`encrypt: true`.

## Before you start

- MageML with the integrations: `uv pip install "mage-ml[integrations]"`. It installs the
  engine (`mage-service`, Linux x86_64 and aarch64, macOS on Apple silicon), which runs the
  SQL Server source and the PostgreSQL destination. No ODBC driver is needed.
- Docker, and `pymssql` to fill the table: `uv pip install pymssql`.

## 1. Start the servers and fill a table

```bash
docker run -d --name sqlserver -p 1433:1433 jonathanpotts/babelfishpg:BABEL_5_4_0__PG_17_7
docker run -d --name postgres -p 5432:5432 -e POSTGRES_PASSWORD=postgres postgres:17
sleep 20
python - <<'PY'
import pymssql

connection = pymssql.connect(server='127.0.0.1', port='1433', user='babelfish_user',
                             password='12345678', database='master', autocommit=True)
cursor = connection.cursor()
cursor.execute('''CREATE TABLE dbo.orders (id BIGINT PRIMARY KEY, customer NVARCHAR(50),
    amount DECIMAL(10, 2), status NVARCHAR(20), updated_at DATETIME2(6))''')
cursor.executemany('INSERT INTO dbo.orders VALUES (%d, %s, %s, %s, %s)', [
    (i, f'c{i % 50}', f'{i * 1.25:.2f}', 'placed', f'2026-01-01T{i // 60 % 24:02d}:{i % 60:02d}:00')
    for i in range(1, 1001)])
PY
```

## 2. Build the pipeline

Start MageML (`mage start sqlserver_demo`), then follow
[How to build a data integration pipeline](data-integration-pipeline.md):

1. **New pipeline** → **Data integration**.
2. Source **MSSQL**, with this configuration, then select the stream `orders`:

   ```yaml
   host: 127.0.0.1
   port: 1433
   database: master
   schema: dbo
   username: babelfish_user
   password: "12345678"
   encrypt: false
   ```

3. In the stream's settings: replication method **INCREMENTAL** with `updated_at` as the
   bookmark, unique constraint `id`, conflict method **UPDATE**.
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

Run the pipeline once (**Run@once** in its triggers). It copies the 1,000 orders and keeps
the newest `updated_at` it read.

## 4. Change two orders and run again

```bash
python - <<'PY'
import pymssql

connection = pymssql.connect(server='127.0.0.1', port='1433', user='babelfish_user',
                             password='12345678', database='master', autocommit=True)
connection.cursor().execute(
    "UPDATE dbo.orders SET status = 'shipped', updated_at = '2026-02-01' WHERE id IN (1, 2)")
PY
```

Run the pipeline again: it reads the rows from the kept `updated_at` on and updates them in
PostgreSQL by their `id`.

## 5. Check the table

```bash
docker exec postgres psql -U postgres -c "
  SELECT COUNT(*), COUNT(*) FILTER (WHERE status = 'shipped') FROM public.orders"
```

1,000 rows, two shipped.

## Clean up

```bash
docker rm -f sqlserver postgres
```

## Next

- [MSSQL source](../data-integrations/sources/mssql.md): types, values, what it cannot read.
- [PostgreSQL to SQL Server](postgres-to-sqlserver.md): the other way.

# Load a PostgreSQL table into SQL Server

*Copy a PostgreSQL table into SQL Server with a data integration pipeline, then update the rows that changed.*

You copy a PostgreSQL table of customers into SQL Server, then change ten customers and run
again: the second run updates them by key. It takes about ten minutes. The server here is
Babelfish for PostgreSQL, which speaks SQL Server's protocol; a SQL Server of your own works
the same with `encrypt: true`.

## Before you start

- MageML with the integrations: `uv pip install "mage-ml[integrations]"`. It installs the
  engine (`mage-service`, Linux x86_64 and aarch64, macOS on Apple silicon), which runs the
  PostgreSQL source and the SQL Server destination. No ODBC driver is needed.
- Docker.

## 1. Start the servers and fill a table

```bash
docker run -d --name sqlserver -p 1433:1433 jonathanpotts/babelfishpg:BABEL_5_4_0__PG_17_7
docker run -d --name postgres -p 5432:5432 -e POSTGRES_PASSWORD=postgres postgres:17
sleep 20
docker exec postgres psql -U postgres -c "
  CREATE TABLE customers (id bigint PRIMARY KEY, name text, city text, joined_at timestamptz,
    vip boolean);
  INSERT INTO customers SELECT i, 'customer ' || i, 'Zürich',
    '2026-01-01'::timestamptz + i * interval '1 hour', i % 10 = 0
  FROM generate_series(1, 3000) i"
```

## 2. Build the pipeline

Start MageML (`mage start sqlserver_demo`), then follow
[How to build a data integration pipeline](data-integration-pipeline.md):

1. **New pipeline** → **Data integration**.
2. Source **PostgreSQL**, then select the stream `customers`:

   ```yaml
   database: postgres
   host: 127.0.0.1
   port: 5432
   username: postgres
   password: postgres
   schema: public
   ```

3. In the stream's settings: unique constraint `id`, conflict method **UPDATE**.
4. Destination **MSSQL**, writing the table `customers` of the schema `dbo`:

   ```yaml
   host: 127.0.0.1
   port: 1433
   database: master
   schema: dbo
   table: customers
   username: babelfish_user
   password: "12345678"
   encrypt: false
   ```

## 3. Run it

Run the pipeline once (**Run@once** in its triggers). It makes the table (`BIGINT`,
`NVARCHAR`, `DATETIMEOFFSET`, `BIT`) and loads the 3,000 customers by bulk load.

## 4. Change ten customers and run again

```bash
docker exec postgres psql -U postgres -c "UPDATE customers SET city = 'Bern' WHERE id <= 10"
```

Run the pipeline again: the batch is staged, the ten changed rows are updated by `id`, and
nothing is added twice.

## 5. Check the table

```bash
python - <<'PY'
import pymssql

cursor = pymssql.connect(server='127.0.0.1', port='1433', user='babelfish_user',
                         password='12345678', database='master').cursor()
cursor.execute("SELECT COUNT(*), SUM(CAST(vip AS INT)), "
               "SUM(CASE WHEN city = 'Bern' THEN 1 ELSE 0 END) FROM dbo.customers")
print(cursor.fetchone())
PY
```

`(3000, 300, 10)`: every customer once, 300 VIPs, ten in Bern. (`uv pip install pymssql`
for this check.)

## Clean up

```bash
docker rm -f sqlserver postgres
```

## Next

- [MSSQL destination](../data-integrations/destinations/mssql.md): types, bulk load, upserts.
- [SQL Server to PostgreSQL](sqlserver-to-postgres.md): the other way.

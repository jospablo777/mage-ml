# Load a JSON API into PostgreSQL

*Load the rows of a JSON API into a PostgreSQL table with a data integration pipeline, nested values included.*

You load the orders a JSON API answers into a PostgreSQL table, with the API source's
`response_parser` picking the list out of the answer. A local web server stands in for the
API, so the tutorial runs without an account. It takes about ten minutes.

## Before you start

- MageML with the integrations: `uv pip install "mage-ml[integrations]"`. It installs the
  engine (`mage-service`, Linux x86_64 and aarch64, macOS on Apple silicon), which runs the
  API source and the PostgreSQL destination.
- Docker, for PostgreSQL.

## 1. Serve an API answer

```bash
mkdir -p api && cd api
python - <<'PY'
import json

orders = [
    {'id': i, 'customer': f'c{i % 50}', 'amount': round(i * 1.25, 2), 'paid': i % 3 != 0,
     'items': [{'sku': f'sku-{i % 7}', 'quantity': i % 4 + 1}],
     'shipped_at': f'2026-01-{i % 28 + 1:02d}T10:00:00Z' if i % 5 else None}
    for i in range(1, 1001)
]
with open('orders.json', 'w') as file:
    json.dump({'data': {'orders': orders, 'count': len(orders)}}, file)
PY
python -m http.server 8000 &
cd ..
docker run -d --name postgres -p 5432:5432 -e POSTGRES_PASSWORD=postgres postgres:17
```

## 2. Build the pipeline

Start MageML (`mage start api_demo`), then follow
[How to build a data integration pipeline](data-integration-pipeline.md):

1. **New pipeline** → **Data integration**.
2. Source **API**, with this configuration, then select the stream `api`:

   ```yaml
   url: http://127.0.0.1:8000/orders.json
   response_parser: data.orders
   ```

   The columns are typed from the rows: `id` integer, `customer` text, `amount` number,
   `paid` boolean, `items` an array, `shipped_at` text.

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

## 3. Run it and check the table

Run the pipeline once (**Run@once** in its triggers), then:

```bash
docker exec postgres psql -U postgres -c "
  SELECT COUNT(*), SUM(amount), COUNT(*) FILTER (WHERE paid), COUNT(shipped_at)
  FROM public.orders"
docker exec postgres psql -U postgres -c "
  SELECT (items::text[])[1]::jsonb FROM public.orders WHERE id = 1"
```

1,000 orders, their amounts adding up to 625,625, 667 of them paid and 800 shipped. An
array column is text in PostgreSQL's array format, each item its JSON: the first order's
first item is `{"sku": "sku-1", "quantity": 2}`.

## Clean up

```bash
kill %1; docker rm -f postgres && rm -r api
```

## Next

- [API source](../data-integrations/sources/api.md): CSV, Excel and JSON answers, queries and
  payloads.
- [PostgreSQL destination](../data-integrations/destinations/postgresql.md).

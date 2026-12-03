# Index a MongoDB collection in Elasticsearch

*Index a MongoDB collection in Elasticsearch with a data integration pipeline, one index per month of each document's date, the destination on the engine.*

You build a data integration pipeline that indexes a MongoDB collection of 100,000 orders
in Elasticsearch, one index per month of each order's date, with the order's `_id` as the
document id. You run it twice and check that the second run replaces the documents. It
takes about ten minutes.

## Before you start

- MageML with the integrations and the MongoDB source's libraries:
  `uv pip install "mage-ml[integrations]" "mage-integrations[mongodb]"`. The first installs
  the engine (`mage-service`, Linux x86_64 and aarch64, macOS on Apple silicon), which runs
  the Elasticsearch destination; the source runs on Python.
- Docker, for MongoDB and Elasticsearch.

## 1. Start MongoDB with orders, and Elasticsearch

```bash
docker run -d --name mongodb -p 27017:27017 mongo:7.0
docker run -d --name elasticsearch -p 9200:9200 -e discovery.type=single-node \
  -e xpack.security.enabled=false -e ES_JAVA_OPTS="-Xms512m -Xmx512m" \
  docker.elastic.co/elasticsearch/elasticsearch:8.19.3
sleep 30
docker exec mongodb mongosh --quiet shop --eval '
  const start = new Date("2026-01-01T00:00:00Z");
  for (let page = 0; page < 10; page++) {
    const docs = [];
    for (let i = page * 10000; i < (page + 1) * 10000; i++) {
      docs.push({n: i, customer: "c" + (i % 5000), amount: (i % 10000) / 100,
                 at: new Date(start.getTime() + i * 60 * 1000)});
    }
    db.orders.insertMany(docs);
  }
  print(db.orders.countDocuments());'
```

The orders are a minute apart, from January to March 2026.

## 2. Build the pipeline

Start MageML (`mage start search_demo`), then follow
[How to build a data integration pipeline](data-integration-pipeline.md):

1. **New pipeline** → **Data integration**.
2. Source **MongoDB**, with this configuration, then select the stream `orders` with the
   replication method `FULL_TABLE`:

```yaml
   host: 127.0.0.1
   port: 27017
   database: shop
   direct_connection: "true"
   ```

3. Destination **Elasticsearch**:

```yaml
   scheme: http
   host: 127.0.0.1
   port: 9200
   index_format: "{% raw %}{{ stream_name }}-{{ to_monthly(at) }}{% endraw %}"
   index_schema_fields:
     orders:
       at: at
   bulk_kwargs:
     chunk_size: 2000
   ```

   `{% raw %}` keeps MageML from reading `index_format` as one of its own templates: the
   destination renders it for each document. Each order's `_id` becomes its document's id
   (a document cannot hold an `_id` field).

## 3. Run it

Run the pipeline once (**Run@once** in its triggers). The destination's block run logs an
`Export data completed.` line per 2,000 documents, with `records_inserted` and `write_ms`.

## 4. Check the indices

```bash
curl -s "localhost:9200/_cat/indices/orders-*?v&h=index,docs.count&s=index"
curl -s "localhost:9200/orders-*/_search?size=1&sort=at:asc" | python3 -m json.tool
```

Three indices: `orders-2026.01` with 44,640 documents (31 days of minutes),
`orders-2026.02` with 40,320, and `orders-2026.03` with 15,040. The first document's `_id` is
the order's ObjectId as text, and its `at` is `2026-01-01T00:00:00+00:00`.

## 5. Run it again

Run the pipeline again and repeat step 4: the same indices and counts. Each document's
`_id` comes from the order, so the second run replaces the documents instead of adding
new ones.

## Clean up

```bash
docker rm -f mongodb elasticsearch
```

## Next

- [Elasticsearch destination](../data-integrations/destinations/elasticsearch.md): index
  templates, metadata fields, bulk settings, refused documents.
- [Copy a MongoDB collection into another database](mongodb-copy.md).

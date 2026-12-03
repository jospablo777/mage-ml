# Copy a MongoDB collection into another database

*Copy a MongoDB collection into another database with a data integration pipeline, the destination on the engine, then run it again after the source loses documents.*

You build a data integration pipeline that copies a MongoDB collection of 200,000 documents
into another database, run it, remove a tenth of the source's documents, and run it again:
the copy follows the source. It takes about ten minutes.

## Before you start

- MageML with the integrations and the MongoDB source's libraries:
  `uv pip install "mage-ml[integrations]" "mage-integrations[mongodb]"`. The first installs
  the engine (`mage-service`, Linux x86_64 and aarch64, macOS on Apple silicon), which runs
  the MongoDB destination; the source runs on Python.
- Docker, for MongoDB.

## 1. Start MongoDB with a source collection

```bash
docker run -d --name mongodb -p 27017:27017 mongo:7.0
sleep 5
docker exec mongodb mongosh --quiet shop --eval '
  const start = new Date("2026-01-01T00:00:00Z");
  for (let page = 0; page < 20; page++) {
    const docs = [];
    for (let i = page * 10000; i < (page + 1) * 10000; i++) {
      docs.push({n: i, customer: "c" + (i % 5000), amount: (i % 10000) / 100,
                 at: new Date(start.getTime() + i * 1000), tags: ["a", String(i % 3)]});
    }
    db.orders.insertMany(docs);
  }
  print(db.orders.countDocuments());'
```

## 2. Build the pipeline

Start MageML (`mage start mongodb_demo`), then follow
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

3. Destination **MongoDB**, writing the collection `orders` of the database `copy`:

```yaml
   connection_string: mongodb://127.0.0.1:27017/?directConnection=true
   db_name: copy
   table_name: orders
   ```

## 3. Run it

Run the pipeline once (**Run@once** in its triggers). The destination's block run logs an
`Export data completed.` line per 10,000 documents, with `records_inserted` and `write_ms`.

## 4. Check the copy

```bash
docker exec mongodb mongosh --quiet --eval '
  for (const name of ["shop", "copy"]) {
    const orders = db.getSiblingDB(name).orders;
    printjson(orders.aggregate([{$group: {_id: null, documents: {$sum: 1},
      amount: {$sum: "$amount"}, first: {$min: "$at"}, last: {$max: "$at"}}}]).toArray());
  }
  printjson(db.getSiblingDB("copy").orders.findOne({n: 1}));'
```

Both databases have 200,000 documents with the same sum of `amount` and the same first and
last `at`. The copy's `at` is a date, as in the source; its `_id` is the source's ObjectId as
text, and `_sdc_table_version` holds the version of the sync that wrote it.

## 5. Remove documents from the source and run again

```bash
docker exec mongodb mongosh --quiet shop --eval '
  db.orders.deleteMany({n: {$mod: [10, 0]}}); print(db.orders.countDocuments());'
```

Run the pipeline again and repeat step 4: both databases have 180,000 documents. Each run
is a full table sync with a new version; once it has written every document, the source's
`ACTIVATE_VERSION` message removes the documents of older versions, the ones the source no
longer has. Documents that were there before are replaced by `_id`, not inserted twice.

## Clean up

```bash
docker rm -f mongodb
```

## Next

- [MongoDB destination](../data-integrations/destinations/mongodb.md): conversions, validation,
  keys and their index, versions.
- [MongoDB source](../data-integrations/sources/mongodb.md).

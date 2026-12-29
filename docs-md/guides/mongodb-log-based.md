# Copy only a MongoDB collection's changes

*Copy a MongoDB collection with a LOG_BASED stream, then copy only what changed since from its change stream: new, updated and deleted documents.*

You copy a MongoDB collection into another database with a `LOG_BASED` stream. The first run
copies the whole collection; after you add, change and delete documents, the next run copies
only those changes, read from the collection's change stream. It takes about ten minutes.

## Before you start

- MageML with the integrations: `uv pip install "mage-ml[integrations]"`. It installs the
  engine (`mage-service`, Linux x86_64 and aarch64, macOS on Apple silicon), which runs the
  MongoDB source and destination.
- Docker, for MongoDB. Change streams need a replica set; a one-member set is enough.

## 1. Start MongoDB as a replica set, with orders

```bash
docker run -d --name mongodb -p 27017:27017 mongo:7.0 --replSet rs0 --bind_ip_all
sleep 5
docker exec mongodb mongosh --quiet --eval '
  rs.initiate({_id: "rs0", members: [{_id: 0, host: "localhost:27017"}]})'
sleep 5
docker exec mongodb mongosh --quiet shop --eval '
  const start = new Date("2026-01-01T00:00:00Z");
  const docs = [];
  for (let i = 0; i < 1000; i++) {
    docs.push({n: i, customer: "c" + (i % 50), amount: i / 4,
               at: new Date(start.getTime() + i * 60000)});
  }
  db.orders.insertMany(docs);
  print(db.orders.countDocuments());'
```

## 2. Build the pipeline

Start MageML (`mage start changes_demo`), then follow
[How to build a data integration pipeline](data-integration-pipeline.md):

1. **New pipeline** → **Data integration**.
2. Source **MongoDB**, with this configuration, then select the stream `orders` with the
   replication method `LOG_BASED`:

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

Run the pipeline once (**Run@once** in its triggers). The first run takes the change
stream's position, copies the 1,000 orders, and keeps the position in the pipeline's state.

## 4. Change the source, and run again

```bash
docker exec mongodb mongosh --quiet shop --eval '
  db.orders.insertOne({n: 1000, customer: "new"});
  db.orders.updateOne({n: 7}, {$set: {customer: "changed"}});
  db.orders.deleteOne({n: 8});'
```

Run the pipeline again. It reads the three changes after the kept position, writes them,
and keeps the new position.

## 5. Check the copy

```bash
docker exec mongodb mongosh --quiet copy --eval '
  print(db.orders.countDocuments());
  printjson(db.orders.findOne({n: 7}, {_id: 0, customer: 1}));
  printjson(db.orders.findOne({n: 1000}, {_id: 0, customer: 1}));
  printjson(db.orders.find({_mage_deleted_at: {$ne: null}}, {n: 1, _mage_deleted_at: 1}).toArray());'
```

The copy has 1,001 documents: order 7's customer is `changed`, order 1000 is there, and
order 8 is still there with `_mage_deleted_at`, the time it was deleted (a destination keeps
deleted documents and rows marked this way). Each document's `_id` is the source's ObjectId.
Run the pipeline once more without changes and it writes nothing.

## Clean up

```bash
docker rm -f mongodb
```

## Next

- [MongoDB source](../data-integrations/sources/mongodb.md): how each replication method reads.
- [Copy a MongoDB collection into another database](mongodb-copy.md), with full table
  syncs.

# MongoDB

![MongoDB](https://upload.wikimedia.org/wikipedia/commons/thumb/9/93/MongoDB_Logo.svg/2560px-MongoDB_Logo.svg.png)

<br/>

## Configuration

To set up the MongoDB source, provide the following configuration parameters:

| Key              | Description                                                                 | Sample Value         |
| ---------------- | --------------------------------------------------------------------------- | -------------------- |
| `database`       | Name of the database you want to read data from.                            | `company`             |
| `host`           | Hostname of your MongoDB server.                                             | `127.0.0.1`           |
| `password`       | Password for the user to access the database.                               | `abc123...`           |
| `port`           | Port on which MongoDB is running (typically `27017`).                       | `27017`               |
| `user`           | Username that will access the database.                                     | `admin`               |
| `replica_set`    | (Optional) Name of the replica set, if any.                                  | `optional`            |
| `ssl`            | (Optional) Use SSL for the connection. Default is `false`.                   | `false`               |
| `authSource`     | (Optional) Authentication source database name.                             | `the_database`        |
| `authMechanism`  | (Optional) Authentication mechanism. Default is none. Example: `SCRAM-SHA-256`. | `SCRAM-SHA-256`    |
| `direct_connection` | (Optional) `"true"` connects to this server only, not its replica set.    | `"true"`              |
| `verify_mode`    | (Optional) With `ssl`, `"false"` accepts any certificate. Default `"true"`. | `"true"`              |
| `discover_sample_size` | (Optional) Documents read per collection to type its fields; 0 reads them all. | `0`          |

`host` can also be a connection URI (`mongodb://...` or `mongodb+srv://...`); the other
settings then add to it.

<br/>

## Run MongoDB Locally

You can run a local instance of MongoDB using Docker:

```bash
docker run -p 27017:27017 \
  -e MONGO_INITDB_ROOT_USERNAME=admin \
  -e MONGO_INITDB_ROOT_PASSWORD=password \
  --name mongo \
  mongo:latest
```

<br/>

## How the source reads

The source runs on the engine (`mage-service`), installed with
`uv pip install "mage-ml[integrations]"` (Linux x86_64 and aarch64, macOS on Apple
silicon). It writes the catalog, records, state and versions that MageML's Python program
wrote, which it replaced.

- Discovery types each top-level field by the BSON types its values have in every document
  (or in `discover_sample_size` of them): integers, numbers (doubles and Decimal128),
  booleans, objects, arrays, and text for the rest; dates and timestamps are text with the
  `date-time` format.
- `FULL_TABLE` reads every document in `_id` order. A run cut short continues after the
  last `_id` it wrote, up to the largest `_id` the run started with. Each sync has a
  version, and `ACTIVATE_VERSION` messages let a destination remove the documents of older
  versions (the MongoDB destination does).
- `INCREMENTAL` reads the documents whose replication key is at or after the bookmark, in
  that key's order; the key can be a date, a number, text, an ObjectId, a timestamp, a
  UUID (BSON binary subtype 4, bookmarked as its text with `replication_key_type: UUID`, as
  singer-io's tap-mongodb wrote it) or binary data (bookmarked as base64, `bytes`). The
  Python source failed on UUID and binary keys.
- A connection that drops during a read (a failover, a network cut, a server that
  restarts) does not end the sync: the read continues on a new connection after the last
  document written, after 1, 2, 4, 8 and 16 seconds (`MAGE_SINGER_RETRIES`,
  `MAGE_SINGER_RETRY_SECONDS`), every document once. An `INCREMENTAL` read continues from
  the last replication key value without the documents of that value already written.
- A STATE line follows every 1,000 documents.
- Values: ObjectIds as their hex text, dates as `2026-01-02T03:04:05.123000Z`, binary data
  as base64, Decimal128 as its exact decimal, regular expressions, code and DBRefs as
  objects. `MinKey` and `MaxKey` fields are left out. A NaN or infinite double stops the
  run: JSON has no such numbers.
- `LOG_BASED` reads the collection's change stream, which needs a replica set or a sharded
  cluster. The first run takes the stream's position, copies the collection (as a full
  table sync, with its versions), and keeps the position in the state; each later run reads
  the changes after it until it has caught up. Inserts, updates (the whole document as it
  is now) and replacements are records with `_mage_deleted_at` null; a delete is the
  document's `_id` with `_mage_deleted_at`, the time it was deleted. The stream's key is
  `_id` unless the catalog names one, so destinations replace documents by it. A dropped or
  renamed collection makes the next run copy it again. (The Python program failed on
  `LOG_BASED`.) The [MongoDB changes tutorial](../../guides/mongodb-log-based.md) runs one.

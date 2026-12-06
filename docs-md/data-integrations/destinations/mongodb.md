# MongoDB

*How to configure MongoDB as a destination in MageML to write data to a MongoDB database using a connection string.*

## Overview

Use **MongoDB** as a destination in MageML to export records from your pipelines directly into a MongoDB collection. This is ideal for persisting semi-structured JSON data, powering APIs, or integrating with operational data systems.

Each record from your pipeline will be inserted as a document in the specified MongoDB collection. If no collection name is provided, MageML uses the stream name as the collection name.

---

## Configuration Parameters

| Key                | Description                                                                                     | Example Value                                  | Required |
|---------------------|-------------------------------------------------------------------------------------------------|------------------------------------------------|----------|
| `connection_string` | MongoDB connection URI string, including hostname and port.                                     | `mongodb://mongodb0.example.com:27017`         | ✅        |
| `db_name`           | Name of the MongoDB database where documents will be stored.                                    | `admin`                                        | ✅        |
| `table_name`        | *(Optional)* Name of the MongoDB collection to write to. If omitted, the stream name is used.   | `user_profiles`                                | ❌        |

---

## Notes

- The `connection_string` should include any authentication, cluster details, or replica set info as needed (e.g., `mongodb+srv://user:pass@cluster0.mongodb.net/`).
- If `table_name` is not set, MageML uses the name of the stream that produced the data, URL quoted (`my stream` becomes `my%20stream`).
- Without key properties, each record is inserted as a document. With key properties, each record updates the document its keys select, or inserts it.
- `add_record_metadata: true` adds singer-sdk's `_sdc_*` fields to each document.

---

## How the destination writes

The destination runs on the engine (`mage-service`), installed with
`uv pip install "mage-ml[integrations]"` (Linux x86_64 and aarch64, macOS on Apple
silicon). It writes the documents, field names, value types and state that MageML's Python
program wrote, which it replaced. Measured on 120,000 records of 8 fields (MongoDB 7 in
Docker, Apple silicon):

| | Python program (removed) | Engine |
| --- | --- | --- |
| Inserted (no key properties) | 6.8 s, 291 MB | 0.8 s, 85 MB |
| Upserted by key into an empty collection | 1,328 s, 383 MB | 2.7 s, 100 MB |
| Upserted again | | 2.0 s |

- A value that is not of its column's type is converted to it when the column has one
  type: `"42"` in an integer column is stored as 42, `"yes"` in a boolean column as true,
  `"['a', 'b']"` in an array column as a list, 5 in a string column as `"5"`. Then each
  record is checked against the stream's schema, formats included (`date-time`, `date`,
  `time`, `email`, `ipv4`, `ipv6`, `uuid`), and a record that fails stops the run. A field
  the schema does not have stops it too.
- Integers are stored as 32-bit when they fit, 64-bit otherwise; past 64 bits the run
  stops. `date-time` and `date` fields are stored as dates in UTC, to the millisecond.
  `time` fields stay text.
- An `_id` key holding an ObjectId's 24 hex digits selects the document with that
  ObjectId.
- Key fields get an index when the collection has none that starts with them, so each
  update finds its document without reading the whole collection. A key on `_id` needs
  none.
- Records are written every 100,000 and at the end; updates go in commands of up to
  10,000. A command that failed because the connection was lost is sent again.
- `ACTIVATE_VERSION` messages (full table syncs from sources that send versions, such as
  MongoDB's) remove the documents of older versions once the new version is written; each
  document of such a stream holds its version in `_sdc_table_version`.
- A null in a field whose type leaves null out stops the run (the Python program stored
  the text `None`).
- `stream_maps` (singer-sdk's inline mappings) stops the run with that reason: the engine
  does not read it, and records would reach the destination unmapped. Transform them in a
  transformer block before the destination.

---

## Example Configuration

```yaml
connection_string: mongodb://mongodb0.example.com:27017
db_name: analytics
```

---

## Related Resources

- [MongoDB Connection String URI Format](https://www.mongodb.com/docs/manual/reference/connection-string/)
- [MongoDB Collections vs Tables](https://www.mongodb.com/docs/manual/core/databases-and-collections/)

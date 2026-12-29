# How to build a data integration pipeline

*The steps to build a data integration pipeline.*

## Demo video

[Video](https://user-images.githubusercontent.com/1066980/196870752-6d1b0219-8fc0-419c-99d7-677bdcf3fc0a.mp4)

---

## Requirements

Data integration sources and destinations need the `integrations` extra: the engine, which
runs 23 connectors ([which](../data-integrations/overview.md#connector-extras)), and the
`mage-integrations` package. A Python connector with libraries of its own needs its extra
too, such as `mage-integrations[snowflake]`
([Connector extras](../data-integrations/overview.md#connector-extras)); `integrations-all`
installs every one. The Docker image built from the MageML repository's Dockerfile
includes them all. Otherwise add them:

```bash
uv add "mage-ml[integrations,postgres]"
```
```bash
python -m pip install "mage-ml[integrations,postgres]"
```
```bash
uv sync --locked --no-default-groups --extra postgres --extra integrations
```

---

## Add new data integration pipeline

1. Open MageML in your browser and click the **`[+ New pipeline]`** button.
2. Click the dropdown menu option **Data integration**.

---

## Configure source

1. Click the dropdown menu under **Select source** and choose the option you
   want to load data from (e.g. Amplitude).
2. Depending on the chosen source, you’ll need to enter credentials and options
   into the section labeled **Configuration**. For example, if you chose
   Amplitude, you’ll need to enter credentials like this:

   ```yaml
   account: ...
   database: ...
   password: "{{ env_var('PASSWORD') }}"
   schema: ...
   table: ...
   username: ...
   warehouse: ...
   ```

   **Best practices**: you can interpolate values in the configuration using the
   following syntax:

   1. `"{{ env_var('SECRET_KEY') }}"`: this will extract the value from the
      `SECRET_KEY` key in your environment variables.
   2. `"{{ variables('SECRET_KEY') }}"`: this will extract the value from the
      `SECRET_KEY` key in your
      [runtime variables](../getting-started/runtime-variable.md).

   You can also add a prefix to output tables by configuring the following variables in the `source` configuration yaml:

   ```yaml
   _patterns:
     destination_table: MY_PREFIX_{{ variables('stream') }}
   ```

3. After you enter in all the credentials, click the button
   **`[View and select streams]`** under the section labeled **Select stream**.
4. In the dialog that opens, choose the stream (aka table) or streams you want
   to load data from.

### Configure stream

After selecting a stream (aka table), you’ll need to configure the schema.

Configuring the schema informs your pipeline on which fields to synchronize, how
to determine if a record is unique, and what to do if there are conflicts (aka
duplicate records).

Here are the steps you can optionally go through:

1. Selected field(s):
   - Check the box next to the field name to include the field in your
     synchronization.
   - Uncheck the ones you don’t want to sync.
2. Field type(s)
   - Each field will have a default field type.
   - Add additional field types or remove them if they don’t fit your needs.
3. Unique field(s)
   - On the right of the field names, there is a box you can check that will
     determine which field(s) need to have unique values.
   - If the box is un-checkable, that means you cannot use that field as a
     unique field.
4. Bookmark field(s)
   - Under the column labeled **Bookmark**, check the box to use the field as a
     way to keep track of progress during synchronization.
   - Upon every synchronization, these columns are used to pick up from where
     the previous synchronization left off. In addition, if a synchronization
     fails midway, these bookmark columns are used to track the record that was
     most recently successful.
   - A bookmark moves after the destination has written a batch. When the server or its
     process stops during a sync, the rows of the batch it was writing are written again
     when the sync goes on (the scheduler continues the run when the server starts
     again): with unique columns (step 3) they are updates or skipped; without them the
     table holds those rows twice. Nothing is left out. A PostgreSQL to PostgreSQL stream
     of 200,000 rows in batches of 2,000, its server killed at 72,000: all 200,000 rows,
     2,001 of them twice without unique columns.
   - The batches of one run read each row once while the table changes, for streams with
     key properties (the table's primary or unique key, which discovery finds): each batch
     after the first continues after the last row of the one before, in the order of the
     bookmark and the keys (PostgreSQL, MySQL and SQL Server sources on the engine). Before
     0.9.3 each read its slice at an offset: a row updated between two batches moved to the
     end, and the row at the next boundary was read by no batch while the bookmark went past
     it. Streams without key properties still read at an offset.
   - A pipeline runs one run at a time: a run started while another is going waits for it
     (see [concurrency](../design/data-pipeline-management.md)). Before 0.9.3 two runs at once
     shared the source's batch files, and rows went missing from both.
5. Replication method
   - `FULL_TABLE`: synchronize the entire set of records from the source. Rows are
     added to the destination table; to replace its contents, see
     [Replace the table on a full table sync](#replace-the-table-on-a-full-table-sync).
   - `INCREMENTAL`: synchronize the records starting after the most recent
     bookmarked record from the previous synchronization run. A bookmark column that is
     not unique is compared with `>=`, so rows that share the last value are not left out:
     the last row of the previous run is read again. Unique columns (step 3) make that
     copy an update or skip it; a bookmark that is itself unique compares with `>`.
   - `LOG_BASED`: the first run reads the table; each later run reads only what changed
     since, from the database's change log, deleted rows included (marked with
     `_mage_deleted_at`). Offered for PostgreSQL (the write-ahead log), MySQL (the binary
     log), SQL Server (change data capture), MongoDB (change streams) and DynamoDB (its
     streams); each source's page says what the database needs.
6. Unique conflict method: choose how to handle duplicate records
   - `IGNORE`: skip the new record if it’s a duplicate of an existing record.
   - `UPDATE`: update the existing record with the new record’s properties.

Once you've configured the schema for the stream, you can optionally check
**Run stream in parallel**. Parallel streams will be attempted to be synchronized
in parallel if there are enough worker resources available. This may speed up the
sync process if you have a large number of streams.

### Editing bookmark property values
   - You can edit the bookmark values for your next sync by editing them
   in the `Bookmark property values` table under the
   **Manually edit bookmark property values** setting in the **Settings** section.
   - The **Manually edit bookmark property values** setting will not appear until
   at least one column is selected as a bookmark field.
   - In order to enable the toggle that displays the `Bookmark property values`
   table, you need to select a destination first.
   - Click the toggle and enter the new value for your bookmark property, and then
   click `Save`. You MUST click the `Save` button in order for the bookmark value
   to be updated.

---

## Configure destination

1. Click the dropdown menu under **Select destination** and choose the option
   you want to export data to (e.g. Snowflake).
2. Depending on the chosen source, you’ll need to enter credentials and options
   into the section labeled **Configuration**. For example, if you chose
   Snowflake, you’ll need to enter credentials like this:

   ```yaml
   account: ...
   database: ...
   password: "{{ env_var('PASSWORD') }}"
   schema: ...
   table: ...
   username: ...
   warehouse: ...
   ```

   Best practices: you can interpolate values in the configuration using the
   following syntax:

   1. `"{{ env_var('PASSWORD') }}"`: this will extract the value from the
      `PASSWORD` key in your environment variables.
   2. `"{{ variables('PASSWORD') }}"`: this will extract the value from the
      `PASSWORD` key in your runtime variables.

### Replace the table on a full table sync

A `FULL_TABLE` stream adds its rows to the destination table. Rows deleted at the source
stay, and without unique columns every sync adds another copy. To empty the table before
each sync, add this to the destination configuration:

```yaml
truncate_before_full_table_sync: true
```

The table is emptied once per run, before the stream's first batch is written; batches of
the same stream never empty each other's rows. `INCREMENTAL` and `LOG_BASED` streams are
not affected, and a table that does not exist yet is created as usual.

| Destination | Statement |
| --- | --- |
| BigQuery, Doris, MySQL, Oracle, PostgreSQL, Redshift, Snowflake, SQL Server | `TRUNCATE TABLE` |
| Teradata | `DELETE FROM ... ALL` |
| Trino | `DELETE FROM` |

With this setting, other destinations fail the sync with a message that they cannot
truncate their table.
The table is empty from the truncate until the first batch commits; readers that must
never see it empty need a staging table and a swap instead.

### Transform records

A Python transformer between the source and the destination gets a stream's records as a
DataFrame and returns the DataFrame to write:

```python
@transformer
def transform(df, *args, **kwargs):
    df['email'] = df['email'].str.lower()
    return df[df['active']]
```

Each call gets up to 10,000 records of the stream, in their order. Rows the function
removes are not written, rows it adds are. The destination's columns and their types come
from the DataFrame it returns. A column of whole numbers with missing values stays whole
numbers (pandas `Int64`).

Code written for one record at a time, such as `df['name'][0]`, needs one record per call:
set **Records per call** to 1 in the block's settings, or `records_per_call: 1` in its
`configuration`. That is about 100 times slower: on a laptop, a transformer that upper
cases one column handled 2,400 records a second one at a time, and 340,000 a second with
10,000 per call.

---

## Run pipeline and start sync

Once you’re done configuring your pipeline, open the pipeline’s **Triggers**
page from the pipeline navigation.

While you’re still in the editor, the breadcrumbs in your header could look like this:
`Pipelines / pipeline name / Editor`.

Once you’re on the pipeline triggers page, create a
[new scheduled trigger](../design/data-pipeline-management.md#create-trigger)
and choose the `@once` interval. For more schedules, read the
[other options here](../orchestration/triggers/schedule-pipelines.md).

### Monitoring pipeline

After you create a scheduled trigger, click the **`[Enable trigger]`** button at
the top of the page. You’ll see a new pipeline run appear shortly on the screen.

You can [click the logs](../observability/logging.md) for that pipeline
run to view the progress of your synchronization. String config values 8 characters
or longer are redacted in the logs and shown as asterisks.

---

## Support

If you get stuck or run into problems, open an issue in
[GitHub issues](https://github.com/jospablo777/mage-ml/issues).

# Delta Sharing

*Share datasets with people outside the project through the open Delta Sharing protocol: pandas, Spark, Power BI and Tableau read them from a profile file.*

MageML serves registered [datasets](datasets.md) through
[Delta Sharing](https://delta.io/sharing/), an open protocol for sharing tables. A recipient
reads them with the Delta Sharing client of their choice (pandas, Spark, Power BI,
Tableau, Databricks) from a profile file you send them. They need no MageML account; their
token reads the share it was made for, and nothing else.

## Shares

A share is a set of tables, each a dataset, and the recipients who read it. Shares are in
`shares.yaml` at the project's root, next to `datasets.yaml`:

```yaml
shares:
  - name: partners
    tables:
      - dataset: daily_sales      # a registered dataset
        schema: sales             # default: default
        name: daily_sales         # default: the dataset id
    recipients: [acme, globex]
```

| Setting | Default | What it does |
| --- | --- | --- |
| `name` | required | The share's name, as recipients see it |
| `tables[].dataset` | required | The registered dataset the table serves |
| `tables[].schema` | `default` | The schema the table is listed under |
| `tables[].name` | the dataset id | The table's name |
| `tables[].include_tagged` | none | [Tagged columns](column-governance.md) to share anyway |
| `recipients` | none | Names of the people or organizations that read the share |

Names are letters, digits, `_` and `-`. `shares.yaml` holds no secret: review and version
it with the code.

## What a table serves

The latest completed run of the dataset's block, as Parquet. The table's version is the id
of that block run: a new run is a new version, and recipients read it at their next query.

Columns with a [tag](column-governance.md), such as an email tagged `pii`,
are left out of the shared table, including tags carried from upstream datasets by name,
unless the table names them in `include_tagged`. MageML writes the table without them
once per version, in `.mage/sharing/files/`.

## Tokens and profile files

Make a recipient's token from the command line:

```bash
mage shares my_project token partners acme --output acme.share
```

`acme.share` is the profile file: the server's address, the token and its expiry. Send it
to the recipient privately; MageML keeps only the token's SHA-256 (in
`.mage/sharing/tokens.json`, out of git) and does not show it again. A token lasts a year
(`--days`). The address is `MAGE_PUBLIC_HOST` followed by `/delta-sharing`; set
`MAGE_PUBLIC_HOST` to the address recipients reach the server at, or pass `--endpoint`.

```bash
mage shares my_project                       # shares, tables, versions, tokens
mage shares my_project revoke partners acme  # removes acme's tokens on partners
```

A token stops working when it expires, when it is revoked, and when its recipient is
removed from the share in `shares.yaml`.

### The Shares page

**Shares** in the navigation lists each share with its tables (the dataset, and the version
recipients read or why there is none) and its recipients (how many tokens, until when).
**New token** makes a recipient's token and shows its profile file once, to copy or
download as `<recipient>.share`; the address it carries is the one in the box above the
shares (the address you use, by default: change it to the one recipients reach).
**Revoke** removes the recipient's tokens. Admins and owners manage shares, since a token
grants its recipient the share's data; the API is `GET /api/data_shares` and `PUT
/api/data_shares/<share>` with `action` `token` or `revoke`.

## Reading a share

With the Python client (`pip install delta-sharing`):

```python
import delta_sharing

profile = 'acme.share'
client = delta_sharing.SharingClient(profile)
print(client.list_all_tables())
sales = delta_sharing.load_as_pandas(f'{profile}#partners.sales.daily_sales')
```

Spark reads `spark.read.format('deltaSharing').load('acme.share#partners.sales.daily_sales')`
with the Delta Sharing connector; Power BI and Tableau have connectors that take the
profile file.

## What the server serves

The protocol's REST API at `/delta-sharing`, under the server's base path: listing shares,
schemas and tables (with paging), a table's version and metadata, and queries. A query
answers with a URL to the table's file, signed and valid for an hour: the client fetches
the file from it (ranges allowed), without the token. Not served: the change data feed,
reading an earlier version, and the Delta format (tables are served as Parquet). Filters
and row limits a client sends are hints, which the protocol lets a server pass over: the
whole table is served, and the Python client cuts it to a limit you give it.

See [Share a dataset with a partner](share-a-dataset.md) for a share made and
read, step by step.

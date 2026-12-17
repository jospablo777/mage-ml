---
name: mageml-share-data
description: Shares datasets with outsiders through Delta Sharing, with a token per recipient and tagged columns left out. Use when a partner, client or other team needs read access to data without a MageML account.
---

# Share data with outsiders

MageML serves registered datasets over Delta Sharing, an open protocol: recipients read
them with pandas, Spark, Power BI or Tableau from a profile file, with no MageML account.
A token reads the share it was made for and nothing else.

## Use another skill when

| The task | Skill |
| --- | --- |
| Register the dataset first | `mageml-datasets` |
| Tag the columns that must not leave | `mageml-sanitize-data` |
| Put the server behind HTTPS on a public address | `mageml-run-server` |
| Share with people inside MageML | `mageml-reports`, `mageml-data-apps` |
| Delta tables you write yourself | `mageml-data-lake` |
| Tokens and who may create them | `mageml-secure-project` |

## Declare a share

The table is a registered dataset (`mageml-datasets`); the share lists it and who reads it:

```yaml
# shares.yaml, at the project's root (no secrets: commit it)
shares:
  - name: partners
    tables:
      - dataset: region_sales     # the dataset id in datasets.yaml
        schema: sales             # default: default
        name: region_sales        # default: the dataset id
        # include_tagged: [region_code]   # tagged columns to share anyway
    recipients: [acme]
```

- **The table is the dataset's latest completed run**, served as Parquet; its version is
  that block run's id. A new run is a new version at the recipient's next read.
- **Tagged columns are left out**: a column tagged `pii` (in `datasets.yaml` or carried
  from upstream) isn't in the shared table unless `include_tagged` names it
  (`mageml-sanitize-data`).

## Give a recipient access

```bash
mage shares <project>                                   # shares, tables, versions, tokens
mage shares <project> token partners acme --output acme.share --days 90
mage shares <project> revoke partners acme              # their tokens stop at once
```

- The profile file holds the endpoint and the token: send it privately. MageML keeps only
  the token's hash and can't show it again; a lost file means a new token.
- The endpoint is `MAGE_PUBLIC_HOST` + `/delta-sharing`; set `MAGE_PUBLIC_HOST` to the
  address recipients reach, or pass `--endpoint https://data.example.com/delta-sharing`.
- A token ends when it expires (365 days by default), is revoked, or its recipient leaves
  `recipients`. Admins and owners manage tokens on the **Shares** page too.

## What the recipient runs

```python
import delta_sharing

profile = 'acme.share'
print(delta_sharing.SharingClient(profile).list_all_tables())
sales = delta_sharing.load_as_pandas(f'{profile}#partners.sales.region_sales')
```

Spark: `spark.read.format('deltaSharing').load('acme.share#partners.sales.region_sales')`
with the Delta Sharing connector. Check a share this way yourself before sending the file.

## Done when

| Claim | Evidence |
| --- | --- |
| The share is declared | `mage shares <project>` lists the share with its tables and versions |
| Personal columns are out | The table a recipient reads has no column tagged `pii` |
| A recipient can read it | With the profile file, `delta_sharing.load_as_pandas(...)` from outside the server returns the rows |
| The token is the recipient's own | One token per recipient, with an expiry, sent privately |
| Access can be taken back | `mage shares <project> revoke <share> <recipient>` was tried, and their next read fails |

## Gotchas

- **Whole tables only**: filters and limits a client sends are hints; the whole latest
  version is served. Share an aggregate or a filtered dataset, not a raw table to be cut
  by the reader.
- **No history and no change feed**: earlier versions and the Delta format aren't served.
  For history, make it part of the dataset (a date column, appended periods).
- **File links are signed for an hour** and fetched without the token: a recipient who
  copies one can pass it on for that hour.
- **The server must be reachable** from the recipient: put it behind HTTPS on a public or
  partner-reachable address (`mageml-run-server`, `mageml-secure-project`).
- **A dataset with no completed run** shows why on `mage shares`, and recipients get no
  table until it runs.

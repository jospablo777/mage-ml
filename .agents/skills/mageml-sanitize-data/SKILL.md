---
name: mageml-sanitize-data
description: Keeps personal data out of sight and out of development, with column tags, masking by role and masked samples. Use when outputs hold personal data, viewers shouldn't see some columns, or developers need production-like data.
---

# Keep personal data safe

Two tools: column tags mask what each role sees wherever MageML shows data, and
`mage data sample` copies production tables to development with identities masked. Guides:
[column tags](https://github.com/jospablo777/mage-ml/blob/main/docs-md/guides/pipelines/column-governance.md),
[development data](https://github.com/jospablo777/mage-ml/blob/main/docs-md/guides/blocks/development-data.md).

## Use another skill when

| The task | Skill |
| --- | --- |
| Who may sign in and what each role may do | `mageml-secure-project` |
| Share a dataset with outsiders, tagged columns left out | `mageml-share-data` |
| Rules on the data's values | `mageml-data-quality` |
| Test pipelines on the masked samples | `mageml-test-pipeline` |
| Passwords and tokens, not personal data | `mageml-connect-data` |
| Look at data safely | `mageml-analyze-data` |

## Tag columns

```yaml
# datasets.yaml
tags:
  finance:
    description: Salaries and payments
    readers: admin              # lower roles see ***
datasets:
  - id: customers
    pipeline: crm_daily
    block: load_customers
    columns:
      email: [pii]              # built in: editors and above read it
      phone: [pii]
      salary: [finance]
```

- Masked wherever MageML shows stored data: ColumnAtlas, block previews, run outputs, CSV
  downloads, the output's analysis; logs lose what looks personal for those roles.
- Tags follow the column downstream: by name, through SQL queries (`email AS contact`), and
  through Python, R or Rust blocks when a column carries the same values.
- A changed copy (`lower(email)`) has other values: below a `pii` column, untagged text that
  looks personal (emails, phones, card numbers, national ids) is masked too, unless tagged
  `public` after review.
- The **Datasets** page suggests **Tag pii** for columns that look personal.

## Masked samples for development

```yaml
# data_samples/dev.yaml
source: {profile: production_readonly, kind: postgres}
key_env: MAGE_SAMPLE_KEY          # 16 characters or more, from a secret store
tables:
  - table: public.customers
    key: id
    sample: {fraction: 0.05}
    columns:
      id: hash                    # keyed hash: tables still join
      email: {fake: email}
      full_name: {fake: name}
      ssn: null
      birth_date: {shift_days: 30, by: id}
    keep:
      country: "not personal at this granularity"
  - table: public.orders
    key: id
    follow: {table: public.customers, column: customer_id}
    columns: {customer_id: hash}
```

```bash
MAGE_SAMPLE_KEY=... mage data sample dev     # writes .mage/dev_data/dev/
```

Rows are drawn by a hash of the key in the source's own SQL, so the same customers appear
in every table; every column not listed under `columns` or `keep` needs a decision.
Sources: PostgreSQL, MySQL, DuckDB, ClickHouse, Snowflake, BigQuery.

## In pipelines

- Drop what a destination doesn't need, early, in the first transformer.
- Hash identifiers with a keyed hash (HMAC with a secret key), not a plain hash: plain
  hashes of emails are reversed by guessing.
- Exported files and shared tables carry no tags: mask before sharing
  (`mageml-share-data`).

## Done when

| Claim | Evidence |
| --- | --- |
| Every personal column is tagged | Each dataset's personal columns carry `pii` (or their tag), including copies under other names downstream |
| A role without the right sees masks | Signed in as a viewer, the column shows masked in ColumnAtlas, previews, run outputs and downloads |
| Development has no real identities | `.mage/dev_data/<name>/` holds masked values, and tables still join on the masked keys |
| The sample key is a secret | `MAGE_SAMPLE_KEY` comes from a secret store and is in no file |
| Files that leave are clean | Exports and shares drop or hash personal columns in the pipeline: tags don't travel with files |

## Gotchas

- **Masking is display, not deletion**: the stored output still holds the values; access to
  the data folder or the database is access to them.
- **A `tags` section MageML can't read** hides outputs (with the error) rather than showing
  them unmasked.
- **Without the sample key**, masked values can't be checked against a guess; keep it secret
  and the same across copies so joins and repeat samples line up.

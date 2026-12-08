# Column tags and masking

*Tag personal columns of datasets, and show their values masked to roles that may not read them: ColumnAtlas, previews, downloads and logs.*

A tag on a dataset's column says what the column holds, such as `pii` for personal data,
and who may read it. People whose role is lower see its values as `***` wherever MageML
shows stored data: ColumnAtlas, block output previews, run outputs, CSV downloads and the
output's analysis. Logs of the pipeline lose what looks personal for them. Tags follow
the column downstream through the pipeline.

## Tag columns

From the dataset on the **Datasets** page: each column shows its tags, and an untagged
column that looks personal shows why (its name, or its values look like emails, phone
numbers, card numbers or national ids) with **Tag pii**. Or in `datasets.yaml`:

```yaml
tags:
  finance:
    description: Salaries and payments
    readers: admin              # who reads it; lower roles see ***
datasets:
  - id: customers
    pipeline: crm_daily
    block: load_customers
    columns:
      email: [pii]
      phone: [pii]
      salary: [finance]
```

| Tag | Readers | |
| --- | --- | --- |
| `pii` (built in) | `editor` | Viewers see personal data masked. Set `pii: {readers: admin}` under `tags` to hide it from editors too |
| `public` (built in) | `viewer` | Reviewed: not personal data. Below a `pii` column, a column whose values look personal is masked for its look (next section); `public` keeps it shown |
| Your own | as set | `readers` is `viewer`, `editor`, `admin` or `owner` |

A tag that is not defined is refused when the dataset is saved, and a `tags` section
that cannot be read stops the outputs of its pipelines from showing (with the error)
rather than showing them unmasked.

## Which outputs

A block's masked columns are the tagged columns of the datasets on it and on the blocks
upstream of it in its pipeline, by name: `email` tagged on `load_customers` is masked in
every later block that outputs a column named `email`. A SQL block also follows its query:
in `SELECT email AS contact, lower(email) AS key FROM {{ df_1 }}`, `contact` and `key` are
masked too, and so are they in the blocks after it. A Python, R or Rust block is not read;
when its stored output lacks a tagged column of the block before it, MageML compares the
values: an output column with exactly that column's values (`df.rename(columns={'email':
'contact'})`) takes its tags.

A changed copy (`df['email'].str.lower()`, a phone formatted again, a subset of the rows)
does not have the same values. So in every block below a `pii` column, an untagged text
column whose values mostly look like emails, phone numbers, card numbers (checked) or
national ids (half or more of its first 1,000 non-empty values) is masked as `pii` too.
Only below `pii`, where personal data can flow: a pipeline without it is not checked. A
column that only looks personal (a support address, an order code) can be tagged `public`
on its dataset to show it. Other derived personal data (a name in upper case, a postal
code) is not recognized by its look; tag the dataset made from it. With sign-in turned
off, nothing is masked.

## What is masked where

| Where | For a reader without the tag |
| --- | --- |
| ColumnAtlas | Values show as `***`; the column's summary keeps its counts (rows, missing, distinct) without values; it cannot be used to filter or sort, since a filter on a guessed value would tell whether someone is in the data |
| Block outputs and run outputs | The table preview shows `***` |
| CSV download of an output | `***` in the column |
| The output's analysis | The column's statistics keep counts and rates; its value counts, minimum, maximum and charts are left out |
| Change previews | Sample keys of rows added, removed or changed show `***` in tagged columns; a comparison's text, which can quote values, is hidden; errors are redacted as logs are |
| Logs of the pipeline | Emails, phone numbers (with a country code or in a usual national form), card numbers (checked) and national ids (123-45-6789) are replaced by `***`. A pattern, not the tagged values: other personal data written to logs stays |

Missing values stay missing.

## What masking is not

Masking is for people who read stored data without running code. Anyone who can run a
block (editors, in the notebook or a pipeline) reads the data itself, and an app or a
report shows what its code shows. To keep data from editors, keep it out of the project
they work in: [development data](../blocks/development-data.md) masks it at the source.
The feature store's skew check, which shows feature values, is for editors for the same
reason, and is not masked.

## The API

`GET /api/datasets/<id>` returns, with the dataset:

- `columns`: each output column with its `tags`, `masked` (for the user asking), and for
  an untagged column that looks personal, `suggested: {tag, reason}`;
- `column_tags`: the dataset's `columns` setting, as in `datasets.yaml`;
- `tag_definitions`: each tag with its `readers`.

`POST /api/datasets` (editors) with `columns` sets a dataset's tags. ColumnAtlas metadata
marks masked columns with `masked: true`.

See [Mask personal data for viewers](mask-personal-data.md) for a dataset
tagged and read as a viewer, step by step.

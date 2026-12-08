# Explore the data files of a project

*A pipeline writes a CSV and a Parquet file; open both from the file tree as tables, with summaries over the whole file.*

A click on a CSV, Parquet or other data file in the file tree opens it in
[ColumnAtlas](../blocks/column-atlas.md): its rows, its columns with their types, and a
summary of each column over the whole file. You write a pipeline that exports a file in
each format, then explore both. It takes about five minutes.

## Before you start

A MageML project, here `shop`, and its server running:

```bash
mage start shop
```

## 1. Write the files

Create a pipeline `export_orders` with one data loader, `write_orders`:

```python
import os

import numpy as np
import pandas as pd
from mage_ai.settings.repo import get_repo_path

if 'data_loader' not in globals():
    from mage_ai.data_preparation.decorators import data_loader

@data_loader
def write_orders(*args, **kwargs):
    rng = np.random.default_rng(7)
    rows = 50_000
    orders = pd.DataFrame({
        'order_id': np.arange(1, rows + 1),
        'store': rng.choice(['north', 'south', 'east', 'west'], rows),
        'amount': rng.gamma(2.0, 20.0, rows).round(2),
        'items': rng.integers(1, 8, rows),
        'ordered_at': pd.Timestamp('2026-01-01')
        + pd.to_timedelta(rng.integers(0, 365 * 24 * 60, rows), unit='min'),
    })
    folder = os.path.join(get_repo_path(), 'data')
    os.makedirs(folder, exist_ok=True)
    orders.to_csv(os.path.join(folder, 'orders.csv'), index=False)
    orders.to_parquet(os.path.join(folder, 'orders.parquet'), index=False)
    # The same orders as a folder of Parquet files, one subfolder per store.
    orders.to_parquet(
        os.path.join(folder, 'orders_by_store'), partition_cols=['store'], index=False,
    )
    # A workbook with a sheet per store, its first 1,000 orders each.
    with pd.ExcelWriter(os.path.join(folder, 'stores.xlsx')) as book:
        for store, part in orders.groupby('store'):
            part.head(1_000).to_excel(book, sheet_name=store, index=False)
    return orders
```

Run the block. The folder `data/` now holds `orders.csv` (about 2 MB), `orders.parquet`,
`stores.xlsx` and the folder `orders_by_store`, with a subfolder per store
(`store=east`, `store=north`, ...).

## 2. Open the CSV

In the file tree, open `data` and click `orders.csv`. Instead of the file's text you see a
table: `50,000 rows × 5 columns`, each column with its type (`order_id` Int64, `amount`
Float64, `ordered_at` Datetime) and a small histogram over all 50,000 rows.

The first time, the file is read once into a compact copy (a few seconds for hundreds of
megabytes; the view says "Reading orders.csv" meanwhile). Later clicks open at once, until
the file changes.

- **Sort**: click a column's header.
- **Filter**: Filter, then for example `amount` greater than `100`. The row count shows the
  matching rows out of 50,000.
- **Summaries**: Columns opens the panel with each column's minimum, maximum, missing
  values and most frequent values, over the whole file.
- **The text**: Open as text shows the CSV in the editor, as before. Files over 5 MB open
  as a table only.

## 3. Open the Parquet file

Click `orders.parquet`. It opens the same way, at once: Parquet is read as it is.

## 4. Open the workbook

Click `stores.xlsx`. Its first sheet opens: `1,000 rows × 5 columns`, with the same types
as the CSV, and above the table "Sheet east, the first of 4 (east, north, south, west)".

## 5. Open a folder of Parquet files

Right-click `orders_by_store` and choose **Open as table**. Its files open as one table:
`50,000 rows × 5 columns`. The subfolder names give the `store` column back, as the last
column.

## What opens as a table

| Format | Extensions |
| --- | --- |
| CSV, TSV | `.csv`, `.tsv`, `.tab` |
| JSON lines | `.jsonl`, `.ndjson` |
| Excel and OpenDocument workbooks | `.xlsx`, `.xlsm`, `.xlsb`, `.xls`, `.ods` |
| Parquet | `.parquet`, `.pq` |
| Arrow IPC (Feather) | `.arrow`, `.feather`, `.ipc` |
| The text formats, compressed | gzip or zstd: `.csv.gz`, `.jsonl.zst`, `.json.gz`, ... |
| A folder of Parquet files | right-click the folder, **Open as table** |

A `.json` file opens as text, since it is as often a settings file as data. When it holds an
array of rows (`[{"city": "Lima", "visits": 3}, ...]`), **Open as table** above the
editor shows it in Column Atlas. The array is read a row at a time: a file larger than
memory opens too.

A workbook shows its first sheet; when it has others, the view names them. Its first row
names the columns. A column of numbers, of true and false, or of dates keeps that type;
a column that mixes them (a number and a word) is text, each cell as the sheet shows it.

A CSV's types come from its first 10,000 rows. When a later value does not fit (a `N/A`
after thousands of numbers), the whole file is read as text and the view says which value
and column, so no value turns into an empty cell without notice. A file that cannot be
read (a row with more fields than the header, text that is not UTF-8) says why, and Open
as text still shows it.

A folder opens as one table when it holds Parquet files, in it or in its subfolders, all
with the same columns. A subfolder named `key=value`, as Spark, pandas and Polars write
partitions, adds the column `key`. Files whose names start with `.` or `_` (`_SUCCESS`,
`.part-0.crc`) are left out.

A compressed file is decompressed to disk while it is read; one that would decompress to
more than the cache of converted files holds is refused, saying so, rather than filling
the disk.

Anyone who can read the file's text in the editor can explore it. Settings, such as the
size of the cache of converted files, are in
[ColumnAtlas settings](../blocks/column-atlas.md#settings).

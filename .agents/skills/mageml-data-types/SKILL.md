---
name: mageml-data-types
description: Keeps values and their types exact between databases, pandas 2 and 3, Polars, R, Rust and files. Use when decimals become floats, integers with nulls become floats or objects, times shift zones, or a column changes type between blocks.
---

# Data types across MageML

Types change at boundaries: loading from a database, crossing between languages, writing to
a database or a file. Each boundary has a setting that keeps them exact; the defaults favor
compatibility with older pipelines, not exactness.

## Loading from a database (Python)

Checked here with PostgreSQL (`numeric(10,2)`, `bigint`, a NULL `int`, `timestamptz`, `date`,
`jsonb`, `int[]`, `uuid`, `interval`, text):

| Column | `load()` (default) | `load(..., exact_types=True)` | `load(..., polars=True)` |
| --- | --- | --- | --- |
| numeric(10,2) `1.10` | float64 `1.1` (exactness lost) | `Decimal('1.10')` | `Decimal(10, 2)` |
| bigint `9007199254740993` | int64 | Int64 | Int64 |
| int, NULL | object `None` | Int64 `<NA>` | Int32 null |
| timestamptz | datetime64[us, UTC] | datetime64[us, UTC] | Datetime(us, UTC) |
| date | object (`datetime.date`) | object (`datetime.date`) | Date |
| jsonb | object (dict) | object (dict) | String (JSON text) |
| int[] | object (list) | object (list) | List(Int32) |
| uuid, text | str | str | String |
| interval | timedelta64[us] | timedelta64[us] | Duration(us) |

Use `exact_types=True` or `polars=True` for money, identifiers and anything compared exactly.
The DuckDB, MySQL, SQL Server, Trino, MongoDB and S3 clients take `exact_types` and `polars`
too (`mageml-duckdb`, `mageml-postgres`, `mageml-connect-data`). SQL blocks: `exact_numbers: true` in the block's configuration passes the
output to Python with Arrow types (decimals stay decimals).

Zoned timestamps arrive in UTC; convert to a local zone only for display.

## Between blocks and languages

Outputs are stored as Parquet (Arrow) and handed between languages as Arrow. MageML's shape
study sent 23 column types through a block in each language:

- **Python** (pandas 2 or 3, Polars) keeps every value and dtype, fused or not. Between a
  pandas 3 block and a pandas 2 worker, text is `str` on 3 and `object` on 2; nullable
  integers and zoned times are kept.
- **Rust** keeps every value; its outputs are Polars tables, so the type names are Polars'
  (`Int64`, `Datetime(ns)`, `Decimal(38, 9)`, `Struct`, `Binary`).
- **R** changes three: unsigned 64-bit above 2^63 - 1 becomes text, nanosecond times round to
  microseconds, decimals become doubles (15 to 17 digits); integers come back as nullable
  Int64, logicals as nullable booleans, float32 as float64. R blocks log a warning naming each
  changed column.
- A list returned by a block is several outputs; a Polars LazyFrame from a worker arrives
  collected; a `DatetimeIndex` loses its `freq`.

## pandas: the traps

- An integer column with a missing value becomes float64 unless it is `Int64` (nullable);
  keep `pd.array(values, dtype='Int64')` or load with `exact_types`.
- `object` columns hold anything: a fused stage stores and reloads a frame with them, and a
  mix of types fails when written. pandas 3 reads text as `str`; keep it.
- `float64` can't hold every `int64` above 2^53 (`9007199254740993` becomes
  `9007199254740992`).
- NaN and None are different: `isna()` finds both, but databases store NaN as a float value,
  not NULL, unless converted.

## Writing to a database

`export()` creates new tables with the frame's types: integers of each width, nullable
integers, decimals, zoned timestamps, intervals, lists and structs (where the database has
them). Check before trusting:

- `overwrite_types={'amount': 'NUMERIC(10, 2)'}` sets a column's type in a new table.
- Columns named like SQL reserved words (`day`, `date`, `name`) get a `_` prefix unless
  `allow_reserved_words=True`.
- Appending to an existing table converts to its column types: a float into an integer
  column, or text longer than the column, fails or truncates by the database's rules.

## Text and encodings

MageML reads and writes UTF-8 end to end (`'Zoë'` above came back as `'Zoë'`). For data from
other systems: decode files with their real encoding when loading (pandas `encoding=`,
Polars `read_csv(encoding=)`, which `scan_csv` doesn't take), and normalize Unicode
(`unicodedata.normalize('NFC', ...)`) before comparing or using text as a key. Readers per
language, normal forms, sort order and database limits:
[references/encodings.md](references/encodings.md).

## Prove it

```python
@test
def test_amounts_are_exact_decimals(output, *args) -> None:
    from decimal import Decimal

    kinds = {type(v) for v in output['amount'].dropna()}
    assert kinds <= {Decimal}, f'amounts should be Decimal, got {kinds}'
```

Totals reconciled with the source (`mageml-data-correctness`) catch what a type check misses.

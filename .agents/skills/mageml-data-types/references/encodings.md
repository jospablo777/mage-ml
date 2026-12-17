# Text: encodings, Unicode forms and sort order

Text inside MageML is UTF-8: Parquet outputs, Arrow between languages, Python `str`, R
strings, Rust `String` and Polars columns. Problems come in at the edges, from files and
databases in other encodings, and from text that looks equal and isn't.

## Decode at the edge

Decode with the file's real encoding when loading, once; everything after is UTF-8.

| Reader | Non-UTF-8 file (latin-1, cp1252, UTF-16) |
| --- | --- |
| pandas | `pd.read_csv(path, encoding='latin-1')` |
| Polars | `pl.read_csv(path, encoding='latin-1')` decodes in memory; `scan_csv` takes only `utf8` and `utf8-lossy`: convert the file first for lazy scans |
| DuckDB | `read_csv(path, encoding = 'latin-1')` |
| R | `readr::read_csv(path, locale = locale(encoding = 'latin1'))` |
| Rust | Read bytes and decode (the `encoding_rs` crate) before Polars: its strings must be UTF-8 |

- **A UTF-8 reader on latin-1 fails or garbles**: Polars raises `invalid utf-8 sequence`;
  `utf8-lossy` turns `São` into `S�o` and loses the letters for good. Never ship lossy
  reads.
- **Guessing is a last resort**: ask the source for its encoding. cp1252 and latin-1 differ
  only in a few characters (`€`, curly quotes); a guess can pass a test and break later.
- **A byte order mark** (`﻿`) at the start of a UTF-8 file sticks to the first column's
  name: `utf-8-sig` in pandas strips it.

## Normalize before comparing

The same visible text can be different code points: `é` as one character (NFC) or as `e` plus
a combining accent (NFD, common from macOS file names and some APIs). Joins and dedups
treat them as different:

```python
import polars as pl

customers = customers.with_columns(pl.col('name').str.normalize('NFC'))
```

Checked here: `José` in NFC and NFD joined 0 rows; after `str.normalize('NFC')` on both
sides, 1. In Python, `unicodedata.normalize('NFC', text)`; in SQL, PostgreSQL's
`normalize(text, NFC)`. Normalize keys in the block that loads them, before any join.

## Sort and compare order

Sort order depends on the collation, not only the characters:

| Where | `['b', 'B', 'a', 'Á']` sorted |
| --- | --- |
| Polars, pandas, Rust, PostgreSQL `COLLATE "C"` | `B, a, b, Á` (code points) |
| PostgreSQL `COLLATE "und-x-icu"` | `a, Á, b, B` (language rules) |

- A ranking, a `min`/`max` on text, or a merge of sorted inputs can differ between the
  database and a Python block. Sort on keys, not on display text, when results must match.
- Case-insensitive matching: `str.to_lowercase()` after normalizing; `casefold()` in
  Python handles `ß` and similar.

## Databases

- **MySQL `utf8` is 3 bytes**: emoji and some CJK characters fail or are cut. Use `utf8mb4`
  tables and connections (`mageml-mysql`).
- **Length limits count different things**: `VARCHAR(10)` is 10 characters in PostgreSQL and
  MySQL, bytes in some others; a 10-letter name with accents can overflow a byte limit.
- **SQL Server `VARCHAR`** stores the database's code page; use `NVARCHAR` for any language.

## Prove it

```python
@test
def test_names_are_nfc(output, *args):
    import unicodedata

    odd = [n for n in output['name'].dropna() if unicodedata.normalize('NFC', n) != n]
    assert not odd, f'{len(odd)} names not in NFC: {odd[:3]}'
```

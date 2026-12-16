# How block outputs are stored and passed

| A block returns | Stored as | The next block receives |
| --- | --- | --- |
| pandas DataFrame or Series | Parquet | The same frame: dtypes, index, names, missing values |
| pandas frame Parquet can't hold (a column of your objects, repeated column names) | Pickle, with a warning | The same frame; SQL blocks can't read it |
| Polars DataFrame or LazyFrame | Parquet (a LazyFrame is computed first) | The same type |
| pyarrow Table, NumPy array | Its own format | The same type |
| dict, str, int, float | JSON | The same value |
| set, frozenset, your own class's object | Pickle | The same value |
| list | One output per element (`output_0`, `output_1`, ...) | Its elements as separate arguments |
| `None` | Nothing | `{}` |
| generator or iterator | Its type name, with a warning | The type name only: return `list(...)` |

Limits:

- A `DatetimeIndex` loses its `freq`; values and time zone are kept.
- A frame with rows but no columns arrives with no rows.
- R blocks receive tables through Arrow; repeated column names are made unique (`a`, `a.1`).
- From a Python worker (a block in its own environment): a LazyFrame arrives as a DataFrame,
  a generator fails the block, and objects of a class defined in the block's file cross
  only to the same Python version.

Where outputs live: `mage config <project>` shows `variables_dir`; the editor and ColumnAtlas
show them. Old outputs are cleaned with `mage clean-cached-variables`.

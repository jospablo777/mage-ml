# Library majors

## pandas 2 to 3

Checked on pandas 3.0.6, MageML's version.

| pandas 2 code | Under pandas 3 | Write |
| --- | --- | --- |
| `if df['name'].dtype == object` | Text is `str` (`StringDtype`), so this is `False` | `pd.api.types.is_string_dtype(df['name'])` |
| `sub = df[mask]; sub['x'] = 1` to change `df` | Copy-on-write: `df` never changes, and no warning says so | Assign on `df`: `df.loc[mask, 'x'] = 1` |
| `df.copy()` to avoid `SettingWithCopyWarning` | Not needed; doubles memory | Drop it |
| `df['x'][0] = value` (chained) | Never changes `df`; pandas warns `ChainedAssignmentError` | One `.loc[...]` call |
| NaN and NA in Arrow or nullable float columns | One missing value unless `future.distinguish_nan_and_na` is set | Don't rely on NaN being distinct from NA |
| Reading CSV with `-2**63` and missing values | The parser reads `-2**63` as missing | Load with Polars, or MageML's loads with `exact_types` or `polars` |

Find what breaks before upgrading: run the blocks on pandas 2 with
`-W error::FutureWarning`; pandas 2.2 warns about most of these. Blocks that must stay on
pandas 2 run in a Python worker (`mageml-python-workers`).

## Polars 1 to 2

- Nanosecond datetimes built from Python datetimes outside the years 1677 to 2262 wrap
  around (the year 1 becomes 1754): build them in microseconds.
- Run the blocks on Polars 1 with `-W error::DeprecationWarning`, fix each warning, then
  upgrade.

## DuckDB 1 to 2

Every changed call, with its replacement: `mageml-duckdb` (`references/versions.md`).

## Python 3.11 to 3.12

MageML runs Python 3.12 (3.12 to 3.14 from 0.5.0). Workers choose their own Python
(`requires-python`, `.python-version`); a block that needs another Python runs in one.

## The method for any library

1. Record a golden run on the old version.
2. Turn the library's deprecation and future warnings into errors and fix them.
3. Upgrade it, in a worker first when only some blocks use it.
4. Compare with the golden run; look at dtypes too (`mage outputs show`).

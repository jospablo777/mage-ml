---
name: mageml-data-correctness
description: Proves pipelines move data exactly and completely across retries, types and time zones. Use when results must match the source, rows were lost or duplicated, totals drifted, or data is financial or regulated.
---

# Data integrity in MageML

Integrity is about the pipeline keeping data exact; quality (`mageml-data-quality`) is about
the data meeting rules. A pipeline can pass every quality rule and still lose rows.

## Use another skill when

| The task | Skill |
| --- | --- |
| Rules the data must meet (ranges, keys, nulls) | `mageml-data-quality` |
| One type that changes between two systems | `mageml-data-types` |
| The write itself: policy, upsert, transaction | `mageml-export-data` |
| Rows are already wrong in the destination | `mageml-repair-data` |
| Survive failures, not only count rows | `mageml-robustness` |
| Text that arrives garbled | `mageml-data-types` (`references/encodings.md`) |

## No rows lost or duplicated

- **Writes safe to repeat**: upsert by key (`unique_conflict_method='UPDATE'`,
  `unique_constraints`), or replace exactly what the run owns (a table, a partition). A
  plain append duplicates rows on every retry.
- **SQL blocks append by default** and pass their whole table on; use `replace` unless the
  table is meant to grow.
- **Loads stop at 10,000,000 rows** in `mage_ai.io` classes unless you pass `limit=`; the
  cut is only a warning in the log (`more than its limit`). Set
  `MAGE_SQL_ROW_LIMIT_POLICY=error` in the deployment so a cut load fails the block.
- **Incremental loads miss deletes**; use CDC (`LOG_BASED`) or a periodic full reconcile.
- **Streams**: `delivery: exactly_once` where the source and sinks support it; otherwise
  at-least-once, so sinks must upsert.
- **A returned list is several outputs**; return a DataFrame or a dict.

## Values kept exact

| Risk | Keep it exact with |
| --- | --- |
| Decimals rounded through float | `exact_types=True` on loads, `exact_numbers: true` on SQL blocks, `Decimal` columns; contracts with `type: decimal` |
| Integers above 2^53 or with nulls turned into floats | `exact_types=True` (nullable `Int64`); Arrow-typed frames |
| Time zones lost or shifted | Timezone-aware timestamps end to end; store UTC; check one value across each hop |
| Text encodings and truncated columns | Check lengths against the destination's column sizes; PostgreSQL cuts names at 63 bytes |
| R and other languages | Tables cross through Arrow; decimals become doubles in R |

## Reconcile

After the exporter, a custom block compares the source and the destination for the run's
period, so a lost or doubled row fails the run with its numbers:

```python
from os import path

from mage_ai.io.config import ConfigFileLoader
from mage_ai.io.postgres import Postgres
from mage_ai.settings.repo import get_repo_path

if 'custom' not in globals():
    from mage_ai.data_preparation.decorators import custom


@custom
def reconcile_orders(*args, **kwargs):
    """Rows and amounts of the day in the source and in the warehouse must be equal."""
    day = kwargs['day']
    totals = {}
    for profile, table in (('shop', 'shop.orders'), ('warehouse', 'analytics.orders')):
        config = ConfigFileLoader(path.join(get_repo_path(), 'io_config.yaml'), profile)
        with Postgres.with_config(config) as database:
            row = database.load(
                f'SELECT COUNT(*) AS n, COALESCE(SUM(amount), 0) AS total '
                f'FROM {table} WHERE day = %(day)s',
                params={'day': day},
            ).iloc[0]
        totals[profile] = (int(row['n']), float(row['total']))
    (source_rows, source_total), (rows, total) = totals['shop'], totals['warehouse']
    assert rows == source_rows, f'{day}: {source_rows} rows in the source, {rows} copied'
    assert abs(total - source_total) < 0.005, (
        f'{day}: amounts differ, source {source_total}, copied {total}')
    return {'day': day, 'rows': rows, 'total': total}
```

Compare per day or key range, not only grand totals, so a loss is located. Make it the last
block, attached after the exporter (`upstream_blocks: [<exporter>]`).

## Prove it

- **Run twice for the same period** and compare the destination: same rows, same totals.
- **Golden fingerprints** (`mage golden record` / `compare`) catch any change in outputs.
- **Run records** (`mage run-diff`, `mage reproduce`) show what code and packages produced a
  result.
- **Referential checks**: a test that every foreign key of the output exists in its parent
  table, after joins and loads.

## Done when

| Claim | Evidence |
| --- | --- |
| Counts and totals match per period | The reconcile block passes for the run's period, comparing source and destination |
| A second run changes nothing | The destination's counts and totals are equal after running the same period twice |
| No load was cut | `mage logs <project> <run_id> --grep "more than its limit"` prints nothing, or the deployment sets `MAGE_SQL_ROW_LIMIT_POLICY=error` |
| Values are exact | One decimal, one integer above 2^53 and one zoned timestamp read back from the destination equal the source's |
| Keys still join | A `@test` finds no foreign key without its parent row |

## Gotchas

- **`exact_types` changes the frame's dtypes** (pyarrow-backed); downstream code expecting
  NumPy floats may need adjusting.
- **Excel and CSV round-trips lose types**; prefer Parquet between systems.
- **A destination's own type mapping** can still round (a `FLOAT` column); read the
  destination's skill for its types.

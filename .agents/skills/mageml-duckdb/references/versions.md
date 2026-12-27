# DuckDB 1.5 and 2 in MageML

MageML runs on DuckDB 1.5 and 2. Which one a block gets:

| Where | DuckDB |
| --- | --- |
| Python and SQL blocks | The `duckdb` package of the environment: 1.5 from MageML's lock; `uv pip install "mage-ml[duckdb]"` in another environment can install 2 |
| Rust blocks (`mage::duckdb`) | 2, compiled into the block by the `duckdb` crate; opens the files of both versions |
| R blocks | The `duckdb` package of the project's rv library (1.5 in MageML's R environment) |

Check the Python one with `python -c "import duckdb; print(duckdb.__version__)"` in the
environment the server runs.

## The file format

DuckDB 2's own storage format can't be opened by 1.5:

```text
IO Error: Trying to read a database file with version number 69, but we can only read
versions between 64 and 68
```

So that a file one block writes opens in every other block, MageML's connections on DuckDB 2
write the 1.5 format (`storage_compatibility_version = 'v1.5.0'`). That covers SQL blocks,
`mage_ai.io.duckdb.DuckDB`, `mage::duckdb` and development data. Set
`MAGE_DUCKDB_STORAGE_VERSION=latest` once every language of the project runs DuckDB 2.

A connection a block opens itself (`duckdb.connect(path)`) on DuckDB 2 writes the new format,
and from then on that file can't be read by 1.5. Pass the setting, or use MageML's client:

```python
duckdb.connect(path, config={'storage_compatibility_version': 'v1.5.0'})
```

A file in the new format goes back to 1.5 only by export and import: on DuckDB 2,
`EXPORT DATABASE 'dump' (FORMAT parquet)`, then on 1.5 `IMPORT DATABASE 'dump'` into a new
file.

## Block code that breaks on DuckDB 2

Checked on DuckDB 2.0.1 against 1.5.6. The right column works on both unless it says 2 only.

| On 1.5 | On 2 | Write instead |
| --- | --- | --- |
| `con.execute(q).pl()`, `.arrow()`, `.fetch_arrow_table()` | AttributeError | `con.sql(q).pl()`, `con.sql(q).to_arrow_table()` |
| `con.sql(q).fetchone()` | AttributeError: relations keep no result | `con.sql(q).fetchall()[0]`, or `con.execute(q).fetchone()` |
| `rel.fetchmany(n)`, `rel.fetch_df_chunk()`, `rel.execute()` | removed | `rel.to_arrow_reader()` for batches; `rel.iter_rows()` and `rel.materialize()` (2 only) |
| A statement after a failed one in a transaction | `TransactionException: Current transaction is aborted` | `ROLLBACK` after the error, then go on |
| An `execute()` result read partly, then a query through `sql()` | `ResourceInUseException` until the result is read to its end | read results fully (`fetchall`); `con.complete()` or `con.abort()` end them (2 only) |
| `con.sql("CREATE ...")` returns None | runs it and returns a relation | `con.execute()` for DDL and DML |
| A connection used by two threads at once | `ResourceInUseException` | `con.cursor()` per thread |

Other changes listed in DuckDB's Python migration guide
(https://duckdb.org/docs/2.0/clients/python/migration): Python 3.11 or newer; a plain string
in a relation expression is a value, not a column (write `col("x")` for the column and
`lit("x")` for the text); dotted names no longer split into table and column; dicts with
non-string keys become MAPs; `Decimal("1E+2")` becomes DECIMAL(3,0); new relation methods can shadow column names (use
`rel["name"]`). Read it before upgrading a project whose blocks use the Python API directly.

## Upgrade a project to DuckDB 2

1. Find blocks that use DuckDB's Python API directly:
   `grep -rn "duckdb\." data_loaders transformers data_exporters custom`.
   Fix them by the table above.
2. Run the project's pipelines on DuckDB 2 in a separate environment before switching the
   main one: `uv venv /tmp/duck2 && uv pip install --python /tmp/duck2/bin/python
   "mage-ml[duckdb]" "duckdb>=2,<3"`, then `mage run` with that environment
   (`mageml-test-pipeline` compares outputs with golden fingerprints).
3. Keep `MAGE_DUCKDB_STORAGE_VERSION` unset while R blocks read the files.
4. Back up `.duckdb` files first. A file DuckDB 2 wrote in the new format can't be opened by
   the 1.5 a rollback brings back.

Versions of DuckDB, pandas, Polars and Python move together in the `mageml-migrate` skill.

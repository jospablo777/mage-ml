---
name: mageml-rust-blocks
description: Writes fast, idiomatic Rust blocks with Polars, tests and MageML's database and storage clients. Use when writing, fixing or speeding up a Rust block, or moving a slow Python step to Rust.
---

# Write MageML Rust blocks

A Rust block is a `.rs` file in its type's folder with one function found by name. MageML
compiles it into a native binary, passes the upstream outputs as Polars tables, and stores
what it returns. The first build on a machine compiles Polars (minutes); after that a block
builds in about a second. Setting up Rust: `mageml-rust-environment`.

Use Rust where speed matters: CPU-heavy row logic, large joins and aggregations, parsing
many files, model scoring. Keep plain loads and SQL-shaped work in SQL or Python. Rust
doesn't speed up waiting on a database or an API, and a Polars query in Python already
runs in Rust: measure before moving a block (`mageml-optimize-pipeline`).

## Use another skill when

| The task | Skill |
| --- | --- |
| cargo, the linker or a crate is missing, or builds are slow | `mageml-rust-environment` |
| The block is a stream transformer or sink | `mageml-stream-pipeline` |
| Python, R and Rust blocks meet in one pipeline | `mageml-polyglot-pipeline` |
| Decide whether Rust will make the pipeline faster | `mageml-optimize-pipeline` |
| Polars from Python | `mageml-polars` |
| Score with a model from Rust | `mageml-model-inference` |

## The function

| Block type | Function |
| --- | --- |
| Data loader | `fn load_data` |
| Transformer | `fn transform` |
| Data exporter | `fn export_data` |
| Custom | `fn custom` |
| Conditional | `fn condition`, returning `bool` |

Functions named `test_...` are the block's tests: they receive the output and fail the block
by returning an error. Every block starts with `use mage::prelude::*;` (Polars, `anyhow`'s
`Result`, `bail!`, `ensure!`, `.context()`, `serde_json`'s `Value` and `json!`, `Vars`,
`BlockContext`).

```rust
use mage::prelude::*;

/// Paid orders with their total; one row per order.
fn transform(orders: LazyFrame, vars: Vars) -> Result<LazyFrame> {
    let rate: f64 = vars.get_or("eur_rate", 1.0)?;
    Ok(orders
        .filter(col("status").eq(lit("paid")))
        .with_columns([(col("quantity") * col("unit_price") * lit(rate)).alias("total_eur")]))
}

fn test_order_ids_are_unique(output: &DataFrame) -> Result<()> {
    let repeated = output.height() - output.column("order_id")?.n_unique()?;
    ensure!(repeated == 0, "{repeated} orders appear more than once");
    Ok(())
}

fn test_totals_are_not_negative(output: &DataFrame) -> Result<()> {
    let negative = output
        .column("total_eur")?
        .as_materialized_series()
        .lt(0.0)?
        .sum()
        .unwrap_or(0);
    ensure!(negative == 0, "{negative} orders have a negative total");
    Ok(())
}
```

## Inputs and outputs

Parameters fill in order; each table parameter takes the next upstream output:

| Parameter | Gets |
| --- | --- |
| `LazyFrame` / `DataFrame` | The next upstream table, lazily / in memory |
| `Option<...>` of those | The table, or `None` when there is none |
| `Vec<LazyFrame>` / `Vec<DataFrame>` | All remaining upstream tables |
| `Value` | The next upstream dict, list or scalar |
| `Vars` | Variables: `vars.get("day")?` (missing is an error), `vars.get_or("limit", 10_000)?` |
| `BlockContext` | Block and pipeline ids, the partition, a scratch folder removed after the run |

Return a `LazyFrame` or `DataFrame` (one table), a `Value`, `()`, a tuple or `Vec` of tables
(several outputs), `Option<T>` or `Result<T>`. An `Err` or a panic fails the block with its
message and line. Tables cross as Arrow IPC files; an upstream Parquet output is scanned
directly, reading only the columns and rows the block uses.

## Write idiomatic, fast Rust

- **Stay lazy.** Take and return `LazyFrame`; consecutive Rust blocks compile into one
  program and Polars optimizes their queries as one plan, collecting once. Collect only in
  an exporter or when a test needs the data.
- **Express the step in Polars expressions** before reaching for loops; for row logic they
  can't express, iterate over columns, or use Rayon (`rayon` is in the workspace) across
  rows.
- **Propagate errors with `?` and `.context("what failed")`**; no `unwrap()` or `expect()`
  on data. `ensure!` and `bail!` give tests and checks their messages.
- **Borrow instead of cloning**, iterators over index loops, `Option` and `Result` over
  sentinel values. Clippy's advice is the project's style.
- **Load once** in stream transformers: put a model or lookup table in a `LazyLock` at the
  top of the file; it loads once while the stream runs.
- Write the step in the block; small functions in the same file are fine.

Typed parsing of API records, row logic over typed columns, the idioms that keep values
right (`Option` for nulls, `try_from` to narrow), what each common compile error means,
and when Rust won't make a pipeline faster: [references/idioms.md](references/idioms.md).

## Databases and storage

The `mage` crate has clients that read the block's io_config profile; using a module turns
its feature on:

| Module | Reads and writes |
| --- | --- |
| `mage::postgres` | `Postgres::connect()?.query(sql)?`, `.write(&frame, "schema.table", WritePolicy::Replace)?`, `.write_after(&[delete], &frame, table)?` (one transaction) |
| `mage::mysql` | MySQL and MariaDB |
| `mage::mssql` | SQL Server |
| `mage::mongodb`, `mage::clickhouse`, `mage::duckdb`, `mage::redis` | Those databases |
| `mage::storage` | S3, GCS, Azure Blob through Polars' cloud readers |

Each database's options and TLS: its skill (`mageml-postgres`, `mageml-mysql`, ...).

## Check it

```bash
mage rust build <project>                       # every Rust block, every error with its line
mage run <project> <pipeline> --block-uuid <block>
mage run <project> <pipeline>
```

## Done when

| Claim | Evidence |
| --- | --- |
| Every Rust block builds | `mage rust build <project>` exits 0 |
| The block runs alone and in the pipeline | Both `mage run` commands exit 0 |
| Its tests ran | The run prints the block's `test_` functions as passed |
| Errors say what failed | No `unwrap()` or `expect()` on data or I/O; each `?` on I/O has a `.context(...)` |
| It is faster, if speed was the reason | `mage run-timeline <project> <run_id>` before and after shows the block's time fell |

## Gotchas

- **A parameter or return type not in the tables above is a compile error** that lists the
  allowed ones.
- **A variable read with `get` fails when missing**; use `get_or` with a default for optional
  ones, and pass required ones in the run (`--var day=2026-01-31`).
- **Builds share `~/.cache/mage/rust/target`.** Blocks with different `mage` features build
  Polars again per feature set; list common ones in `MAGE_RUST_FEATURES` to build once.
- **Exported services compile Rust blocks into the image**; the machine that runs the service
  needs no Rust.
- MySQL `VERIFY_CA` is refused; use `VERIFY_IDENTITY` (`mageml-mysql`).

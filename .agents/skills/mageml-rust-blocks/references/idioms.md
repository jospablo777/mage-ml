# Rust in blocks: idioms, compile errors, and when not to use Rust

Every snippet here compiled and ran as a MageML block (Polars 0.55, edition 2024).

## Will Rust help?

Measure first (`mage run-timeline <project> <run_id>`). Rust pays where Python itself is the
cost, and nowhere else:

| The slow part is | Rust helps? |
| --- | --- |
| A Python loop over rows, `apply`, `map_elements`, per-row parsing | Yes, often by a large factor |
| A chain of blocks that each store and reload a table | Yes: consecutive Rust blocks compile into one program with one query plan |
| A Polars query in a Python block | Little: it already runs in Polars' Rust engine |
| Waiting on a database, an API or object storage | No: the wait is the same |
| pandas code that Polars expressions can replace | Move it to Polars first (`mageml-polars`); it is less work |

A language that can be faster still lets you write something slower: one `println!` per
row, a clone per row, a collect in the middle of a lazy plan. Compare the same work, on the
same data, before and after.

## Parse into types once

An API loader that indexes into `Value` checks nothing and fails far from the cause. Give
the record a struct; serde reports the field and the line.

```rust
use mage::prelude::*;
use serde::Deserialize;

/// One order as the API sends it. Fields the block doesn't use are left out.
#[derive(Debug, Deserialize)]
struct Order {
    order_id: i64,
    customer: String,
    amount: Option<f64>,       // may be null
    #[serde(default)]
    tags: Vec<String>,         // may be missing
}

fn load_data(vars: Vars) -> Result<DataFrame> {
    let limit: usize = vars.get_or("limit", 10_000)?;
    // In a real loader this is the response body of the HTTP call (`mageml-apis`).
    let body = r#"{"order_id": 1, "customer": "ana", "amount": 20.5, "tags": ["new"]}
{"order_id": 2, "customer": "luis", "amount": null}
{"order_id": 3, "customer": "ana", "amount": 7.25, "tags": ["gift", "new"]}"#;

    let orders: Vec<Order> = body
        .lines()
        .take(limit)
        .enumerate()
        .map(|(number, line)| {
            serde_json::from_str(line).with_context(|| format!("order on line {}", number + 1))
        })
        .collect::<Result<_>>()?;
    ensure!(!orders.is_empty(), "the source returned no orders");

    let ids: Vec<i64> = orders.iter().map(|o| o.order_id).collect();
    let customers: Vec<&str> = orders.iter().map(|o| o.customer.as_str()).collect();
    let amounts: Vec<Option<f64>> = orders.iter().map(|o| o.amount).collect();
    let tags: Vec<u32> = orders
        .iter()
        .map(|o| u32::try_from(o.tags.len()))
        .collect::<Result<_, _>>()
        .context("an order has more tags than fit in u32")?;
    Ok(df!("order_id" => ids, "customer" => customers, "amount" => amounts, "tags" => tags)?)
}
```

- `Option<T>` for what can be null, `#[serde(default)]` for what can be missing: the type
  says which.
- `.collect::<Result<_>>()?` stops at the first bad record with its line; no `unwrap()`.
- Columns borrow from the parsed records (`&str`), so nothing is copied twice.

## Row logic Polars can't express

When a row's result depends on earlier rows in a way expressions can't state, read typed
columns and build the new column in one pass.

```rust
use std::collections::HashMap;

use mage::prelude::*;

/// Each order's amount against what the same customer ordered before, in arrival order.
fn transform(orders: DataFrame) -> Result<DataFrame> {
    let customers = orders.column("customer")?.str()?;
    let amounts = orders.column("amount")?.f64()?;

    let mut seen: HashMap<&str, f64> = HashMap::new();
    let mut risk: Vec<Option<f64>> = Vec::with_capacity(orders.height());
    for (customer, amount) in customers.iter().zip(amounts.iter()) {
        let (Some(customer), Some(amount)) = (customer, amount) else {
            risk.push(None);      // a null stays a null, not a zero
            continue;
        };
        let before = seen.entry(customer).or_insert(0.0);
        risk.push(Some(if *before > 0.0 { amount / *before } else { 1.0 }));
        *before += amount;
    }

    let mut scored = orders.clone();
    scored.with_column(Column::new("risk".into(), risk))?;
    Ok(scored)
}
```

- `.str()?`, `.f64()?`, `.i64()?` give a typed column or an error that names the type it
  found; iterating yields `Option<T>`, one per row.
- `Vec::with_capacity(height)`: one allocation, not a growing one.
- `entry(key).or_insert(..)`: one lookup for read-then-update.
- `let (Some(a), Some(b)) = (..) else { .. }` handles the missing case first and leaves the
  rest unindented.
- Cloning a `DataFrame` or `LazyFrame` is cheap (columns are shared); cloning a `Vec` or
  `String` per row is not.

## Idioms that keep data right

| Instead of | Write | Why |
| --- | --- | --- |
| `value.unwrap()` on data | `value.context("what was expected")?`, or `let Some(v) = value else { bail!(..) }` | A panic loses the reason; an error names it |
| `x as i32` to narrow | `i32::try_from(x).context("...")?` | `as` wraps silently: 3,000,000,000 becomes a negative number |
| `a == b` on computed floats | `(a - b).abs() < tolerance`; sort with `f64::total_cmp` | Rounding differs between runs and platforms |
| `0`, `-1` or `""` meaning "missing" | `Option<T>` | A sentinel is one bug away from being summed |
| `for i in 0..v.len()` | `for item in &v`, `.iter().zip(..)`, `.enumerate()` | No bounds checks, no off-by-one |
| `.clone()` to quiet the borrow checker | Borrow (`&v`, `&str`, `&[T]`), or name the temporary with `let` | A copy made to compile is a copy whose changes are lost |
| `println!` per row | Count, then print one line; `tracing`-style summaries | One write per row dominates the run |
| A `bool` parameter (`load(true)`) | An enum (`Mode::Full`) | The call site says what it means |

## What the compiler says, and the fix

| Error | Usual cause in a block | Fix |
| --- | --- | --- |
| `expected Column, found Series` | `with_column(Series::new(..))` | `Column::new("name".into(), values)` |
| E0382 `use of moved value` | A frame or `Vec` used after it was passed by value | Pass `&frame`, or `.clone()` a frame (cheap), or reorder so the last use moves it |
| E0502 / E0499 `cannot borrow ... as mutable` | Reading a collection while changing it | Finish the read first (collect the keys), then mutate; or `entry()` for maps |
| E0597 `does not live long enough` | A `&str` from a `String` that is dropped at the end of the statement | Bind the owner to a `let` that outlives the borrow |
| E0308 `mismatched types` with `Option` | A nullable column read as plain values | Match the `Option`: `.flatten()`, `let Some(..) else`, or `fill_null` first |
| E0277 `the trait bound ... is not satisfied` | A type Polars can't put in a column, or `?` on an error without `From` | Convert to a supported type; add `.context("..")` or `map_err` |
| E0659 `zip` is ambiguous | A crate named like a module of the Polars prelude | A leading `::`: `use ::zip::ZipArchive;` |
| `the ? operator can only be used in a function that returns Result` | A closure that returns a plain value | Return `Result` from the closure and collect into `Result<Vec<_>>` |

Read the first error only; later ones usually follow from it. `mage rust build <project>`
prints each with the block file's line.

## Before a Rust block is done

- `mage rust build <project>` and the block's tests pass (`mage run ... --block-uuid`).
- Clippy is clean: `cargo clippy --release --workspace` in `<project>/rust`, with
  `CARGO_TARGET_DIR` set to MageML's build folder (`mageml-engineering-practices`).
- No `unwrap()` or `expect()` on data; every `ensure!` and `bail!` says what and how many.
- Nulls are `Option`, never a stand-in value; narrowing uses `try_from`.
- The frame stays lazy until an exporter needs rows; tests take `&LazyFrame`.
- Measured against what it replaced, on the same data.

Sources, ideas only: the Rust API Guidelines; *Effective Rust* (Drysdale); the MIT-licensed
agent guides `leonardomso/rust-skills` and `morganlinton/BeautifulRust`; *Rust for Data*
(rustfordata.com) for when Rust is and isn't faster.

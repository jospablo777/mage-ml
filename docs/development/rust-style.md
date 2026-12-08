# Rust style

MageML's Rust is checked by clippy's `pedantic` group, and CI fails on any finding
(`cargo clippy -- -D warnings`). Each crate sets its lints in `Cargo.toml`:

| Crate | Where |
| --- | --- |
| The `mage` command (`rust/mageml_cli`) | `[lints]` of its `Cargo.toml` |
| ColumnAtlas (`rust/column_atlas`) | `[lints]` of its `Cargo.toml` |
| The pipeline service engine (`mage_ai/pipeline_services/service`) | `[workspace.lints]`, every crate with `[lints] workspace = true` |
| The block SDK (`mage_ai/data_preparation/models/block/rust/sdk`) | `[lints]` of its `Cargo.toml` |

The reference for idiomatic Rust is [Effective Rust](https://github.com/Altair-Bueno/effective-rust).

Each project pins Rust in its `rust-toolchain.toml`, without clippy or rustfmt, so a build
downloads only the compiler. To lint locally, add them once:

```bash
rustup component add clippy rustfmt --toolchain 1.98.0
```

## Lints turned off, and why

| Lint | Why |
| --- | --- |
| `cast_precision_loss` | Counts, sizes and durations shown as `f64` stay far below 2^52. |
| `missing_errors_doc` | A crate's errors are its error enum, documented there. |
| `must_use_candidate` | Flags nearly every getter; `#[must_use]` goes where ignoring a value is a bug. |
| `missing_panics_doc` (engine, block SDK) | Its `expect()` calls hold invariants checked just before, and say which. |
| `too_many_lines` (engine, block SDK) | State machines and dispatchers read best whole; the longest are being split where a piece has a name of its own. |
| `similar_names`, `unused_self`, `match_same_arms` (engine, block SDK); `struct_excessive_bools` (engine) | Pairs like `row`/`rows`, manifest structs that mirror YAML flags, methods kept on their type, and arms that name different cases. |
| `needless_pass_by_value` (block SDK) | Block functions and the entry points generated into a block project's `main.rs` take their arguments by value: the SDK's API. |
| `float_cmp` (ColumnAtlas) | Results match numpy to the bit; comparisons mirror Python's `==`. |

Any other exception is an `#[allow(lint, reason = "...")]` on the item or statement it
covers. Unsafe code (the Kafka, IBM MQ and AWS crates) needs a `// SAFETY:` comment on
each block (`undocumented_unsafe_blocks`).

## Conversions

- Integers: `T::try_from(x)` with what an out-of-range value means, such as
  `usize::try_from(n).unwrap_or(0)` for a negative count. `cast_signed()` and
  `cast_unsigned()` only where the bits are the point (hashes, ids).
- Floats to integers: `mage_num::f64_to_i64` and the others in `crates/num`, which name
  Rust's saturating conversion (NaN is 0). Round first when the code wants a rounding. The
  block SDK builds alone in a block project, without the engine's crates: there an
  `#[allow]` with its reason marks the conversion.
- Hex of bytes: `mage_num::hex`.

## Running the checks

```bash
cd mage_ai/pipeline_services/service
cargo fmt --all --check
cargo clippy --locked --all-targets --all-features -- -D warnings
cargo clippy --locked -p mage-service --all-targets --no-default-features -- -D warnings
cargo test --locked --workspace --all-features
```

The same commands, without `--workspace` and `-p`, in `rust/mageml_cli` and
`rust/column_atlas`.

---
name: mageml-rust-environment
description: Sets up the Rust toolchain, the project's Cargo workspace, crates and the build cache for Rust blocks. Use when Rust blocks can't build, cargo or the linker is missing, a block needs a crate, or builds are slow.
---

# Set up Rust for MageML

Rust blocks need a C toolchain, Rust (through rustup) and the project's Cargo workspace in
`<project>/rust`. MageML's Docker image has all of it, prebuilt. Writing blocks:
`mageml-rust-blocks`.

## Use another skill when

| The task | Skill |
| --- | --- |
| Write the Rust block itself | `mageml-rust-blocks` |
| A whole fresh machine: uv, R, Rust, Docker | `mageml-setup-machine` |
| The build folder fills the disk | `mageml-free-disk-space` |
| Rust blocks inside an exported service | `mageml-export-service` |
| Builds in CI | `mageml-ci-cd` |

## Steps

1. **C toolchain**: macOS `xcode-select --install`; Debian and Ubuntu
   `sudo apt install build-essential pkg-config`.
2. **Rust**: install rustup from https://rustup.rs and accept the defaults, then open a new
   shell (or `source "$HOME/.cargo/env"`). The project pins its Rust version in
   `rust/rust-toolchain.toml`; rustup installs it on the first build.
3. **Check**:

   ```bash
   mage rust status <project>
   ```

4. **Build every block ahead of runs**, so scheduled runs don't wait for the compiler, and
   to see every error with its line:

   ```bash
   mage rust build <project>
   ```

Done when `mage rust status` says "Rust blocks can build" and `mage rust build` succeeds.

## The workspace

| File | Holds | Commit |
| --- | --- | --- |
| `rust/Cargo.toml` | Crates every block can use, under `[workspace.dependencies]` | yes |
| `rust/Cargo.lock` | Their resolved versions | yes |
| `rust/rust-toolchain.toml` | The Rust version | yes |
| `rust/.mage/` | MageML's `mage` crate and one crate per block, generated | no |

Add a crate under `[workspace.dependencies]` (or `mage rust add regex --project <project>`), then use it
in any block. New projects come with `anyhow`, `serde`, `serde_json`, `rayon` and `ureq`.
For more Polars features, add `polars` at the `mage` crate's version with those features.

A heavy crate, or a crate at another version, goes in a named environment,
`rust_environments/<name>/`, chosen by the block or its pipeline:
`mage rust init <project> --environment onnx`.

## The build cache

| Variable | Default | Does |
| --- | --- | --- |
| `MAGE_RUST_TARGET_DIR` | `~/.cache/mage/rust/target` | Compiled code, shared by every project on the machine |
| `MAGE_RUST_FEATURES` | none | `mage` features on for every block (`postgres,storage`), so Polars builds once |
| `MAGE_RUST_BINARY_CACHE_MB` | `5000` | Size of the cache of compiled blocks |
| `MAGE_RUST_BUILD_TIMEOUT_SECONDS` | `7200` | Stops a longer build. DuckDB alone takes over 20 minutes on 4 cores |
| `MAGE_RUST_THREADS` | every core | Threads for Polars and Rayon in a block |

A first build takes about 1.3 GB. Deleting the target folder is safe; the next build
compiles Polars again. `mage storage show` reports its size.

In CI, cache the target folder between runs keyed on `rust/Cargo.lock`.

## Done when

| Claim | Evidence |
| --- | --- |
| The toolchain is found | `mage rust status <project>` reports cargo, the C toolchain and the workspace |
| Every block builds | `mage rust build <project>` exits 0 |
| A second build is fast | Run again without changes, it finishes in seconds: the cache is used |
| Another machine can rebuild it | `rust/Cargo.toml`, `rust/Cargo.lock` and `rust/rust-toolchain.toml` are committed; `rust/.mage/` is not |
| The server finds cargo | A triggered run of a Rust block passes, not only `mage run` from your shell |

## Gotchas

- **"linker `cc` not found"**: the C toolchain is missing (step 1).
- **Every build takes minutes**: `MAGE_RUST_TARGET_DIR` points at a folder that doesn't
  persist (a container's temporary disk); mount or cache it.
- **"Rust blocks need Rust"** after installing: the server's shell doesn't have `cargo` on
  `PATH`; restart it from a new shell.
- **Edit `rust/Cargo.toml`, never `rust/.mage/`**: MageML regenerates it.

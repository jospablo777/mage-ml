# MageML behind a proxy, a private index, or without internet

Each tool fetches from its own place. Point each at what the network allows, then check
with `uv run mage doctor <project>`.

| Tool | Fetches | Point it elsewhere |
| --- | --- | --- |
| uv | Python packages, Python itself | `UV_DEFAULT_INDEX=https://pypi.internal/simple` (or `UV_INDEX_URL`); credentials in `UV_INDEX_<NAME>_USERNAME` and `_PASSWORD`; MageML's package picker reads the same variable |
| rv | R packages | The repositories in `r/rproject.toml` (`rv configure repository add ...`): an internal CRAN mirror (`mageml-r-packages`) |
| cargo | Rust crates | A mirror through source replacement in `~/.cargo/config.toml`, or vendored crates (`mageml-rust-environment`) |
| rustup | The Rust toolchain | `RUSTUP_DIST_SERVER` for a mirror; or install the toolchain once in the image |
| DuckDB | Extensions (`httpfs`, `spatial`) on first use | `SET custom_extension_repository = '...'`, or install them while online into the image (`INSTALL spatial`) |
| Docker | Base images | An internal registry in the Dockerfiles; exported services name their base images in their Dockerfile |
| MageML | A release check against GitHub when the UI loads, at most every 6 hours | `MAGE_UPDATE_CHECK_ENABLED=0` turns it off |

## A proxy

uv, cargo, rustup, R's downloads and Docker read `HTTPS_PROXY` and `NO_PROXY`. Put the
database and object storage hosts in `NO_PROXY` so data doesn't go through the proxy.

A proxy that inspects TLS signs with its own CA: give it to each tool. uv:
`UV_NATIVE_TLS=1` to use the system's certificates, or `SSL_CERT_FILE`; Python clients in
blocks: `REQUESTS_CA_BUNDLE` and `SSL_CERT_FILE`; cargo: `CARGO_HTTP_CAINFO`.

## No internet at all

Build everything on a machine that has it, then move the result:

1. `uv sync --locked` into an image or a folder, with the extras the project uses.
2. R: restore `rv.lock` into the image's library; Rust: `cargo vendor` the workspace's
   crates and build once (`mage rust build <project>`), keeping the build folder.
3. DuckDB: `INSTALL` every extension blocks load, then copy the extension folder
   (`~/.duckdb/extensions`).
4. Run with `MAGE_UPDATE_CHECK_ENABLED=0`.

Test the image with the network off (`docker run --network none ...`) before shipping it:
the first missing download shows up there instead of in production.

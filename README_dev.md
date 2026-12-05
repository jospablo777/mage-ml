# Setting up a Development Environment

This guide is for changing MageML itself. To use MageML, install the released package; see
[Install](README.md#install).

Run these commands from the repository root unless a different directory is specified.

MageML runs on Python 3.12 to 3.14 (`requires-python` in `pyproject.toml`); CI tests 3.12 and 3.14, and the Docker image [uses 3.12](./Dockerfile). Rust 1.98 (installed with [rustup](https://rustup.rs)) builds ColumnAtlas and the engine; `uv sync` compiles ColumnAtlas from `rust/column_atlas`.

Python dependencies are managed with [uv](https://docs.astral.sh/uv/). `pyproject.toml` declares them and `uv.lock` pins the resolved versions. Both files are committed.

Install uv:

```bash
curl -LsSf https://astral.sh/uv/install.sh | sh
```

Then clone the repo:

```bash
git clone https://github.com/jospablo777/mage-ml
cd mage-ml
```

uv downloads a matching Python interpreter on its own, so there is no need to set one up beforehand.

## Installing dependencies

Create the environment with the core runtime and the dev tooling:

```bash
make dev_env
```

That runs `uv sync --locked --group dev`. It creates `.venv` in the repo root and installs the versions recorded in `uv.lock`.

To install the production profile with dbt, cloud SDKs, streaming clients, database drivers, and connectors:

```bash
make dev_env_all
```

Run commands against the environment with `uv run`:

```bash
uv run --no-sync python mage_ai/server/server.py
uv run --no-sync pytest mage_ai/tests/data_preparation/git -v
```

You can also activate `.venv` and use it like any other virtual environment:

```bash
source .venv/bin/activate
```

### Extras

The optional dependency groups in `pyproject.toml` map to the integrations Mage supports. Install the ones you need:

```bash
uv sync --locked --extra postgres --extra dbt --group dev
```

The production image selects `all` and `integrations-all`. Mage, `mage_integrations`, and the local Singer compatibility package share one uv workspace and lockfile. Install the connector package through `--extra integrations` from the repository root (`--extra integrations-all` adds every Python connector's libraries).

The production image uses Debian 13 slim. Compilers and development headers stay in the Python build stage; the runtime receives the installed environments and required native libraries. Docker excludes local environment files and databases at every directory depth.

The image uses uv for package installation and omits pip's bundled dependency copies. Add project requirements through `requirements.txt`; startup applies the runtime constraints before installation.

The `development` and `spark` targets live in `Dockerfile`:

```bash
docker build --target development -t mage-dev .
docker build --target spark -t mage-spark .
```

Sparkmagic runs in `/opt/mage-livy` with its own lockfile and pandas 2. The main environment uses pandas 3. The local Spark target installs `runtimes/local-spark` into `/opt/mage-spark`. Run local jobs with `/opt/mage-spark/bin/spark-submit`; keep pandas conversion inside that environment. The image no longer includes the dbt MySQL adapter: its dependency constraints conflict with the current dbt stack. MySQL source and destination connectors remain available.

The language-server and Kubernetes startup images use the `runtimes/lsp` and `runtimes/pre-start` locks. The optional Spark NLP image uses `runtimes/custom-spark`; its pandas 2 and NumPy 1 constraints are separate from Mage.

The uv workspace has five packages: `mage-ml` (the root), `mage-integrations`, `mageml-singer-python` (`vendor/singer-python`), `column-atlas-native` (`rust/column_atlas`) and `mageml-engine` (`packages/mageml-engine`). Build their wheels with `uv build --all-packages`; `mage-ml` pins the others exactly, so install them together.

SQL Server tests need no driver: MageML connects with pymssql, and the engine speaks SQL Server's protocol itself. Only the test of the Python fallback's SQL Server program needs an ODBC driver (FreeTDS's on Linux, as CI installs it).

### The Rust engine and ColumnAtlas

The engine (`mage-service`) is the cargo workspace in `mage_ai/pipeline_services/service`; ColumnAtlas is `rust/column_atlas`; the Rust block SDK is `mage_ai/data_preparation/models/block/rust/sdk`. In each, CI runs `cargo fmt --check`, `cargo clippy` with `-D warnings` and `cargo test`,
with the features its job in `.github/workflows/build_and_test.yml` lists
([CI and tests](docs/development/ci.md) has the commands).

The Python tests find a locally built engine through `MAGE_ENGINE_PATH` (a `mage-service` binary). Builds take a lot of disk: set `CARGO_TARGET_DIR` outside the repository and `CARGO_INCREMENTAL=0`, and `mage storage clean` removes what Rust blocks leave behind.

### Adding or changing a dependency

Edit `pyproject.toml`, then refresh the lockfile:

```bash
uv lock
```

Commit `pyproject.toml` and `uv.lock` together. CI checks that the lockfile matches the declared dependencies.

`make requirements` generates an untracked requirements export for pip tooling. Edit `pyproject.toml` to change dependencies.

### Running the tests

[CI and tests](docs/development/ci.md) covers every suite, the integration services, the browser tests and what makes CI fail. pytest runs the Python tests, including the `unittest` classes. Synchronize the required extras before running it; `--no-sync` preserves that environment.

```bash
make test
uv run --no-sync pytest mage_ai/tests/data_preparation/git -v
uv run --no-sync pytest --cov=mage_ai --cov-report=term-missing
```

## Mage frontend

If you'll only be contributing to backend code, this section may be omitted.

> [!IMPORTANT]
> _Even if you are only working on UIs, you would still have to have the server running at port `6789`._

The Mage frontend is a Next.js project

```bash
cd mage_ai/frontend/
```

that uses Node 24 and Yarn 1.22.22. Mage serves the production static exports. Build them with `yarn export_prod` and `yarn export_prod_base_path`; `next start` does not serve this export configuration.

```bash
yarn install --frozen-lockfile && yarn dev
```

## Git Hooks

Install Git hooks by running the Make command:

```bash
make install-hooks
```

This will copy the git hooks from `.git-dev/hooks` into `.git/hooks`, and make them executable.

## Pre-Commit

Install the pre-commit hooks:

```bash
uv run pre-commit install
```

Note that this will install both pre-commit and pre-push hooks.

## Run development server

To initialize a development mage project so you have a starting point:

```bash
./scripts/init.sh default_repo
```

Then, to start the dev server for the backend at `localhost:6789` and frontend at `localhost:3000`:

```bash
./scripts/dev.sh default_repo
```

In case you only want the backend:

```bash
./scripts/start.sh default_repo
```

The name `default_repo` could technically be anything, but if you decide to change it, be sure to add it to the `.gitignore` file. You're now ready to contribute!

See this [video](https://youtu.be/mxKh2062sTc?si=5GW_mKF5jOpGEO3I) for further guidance and instructions.

Any time you'd like to build, just run `./scripts/dev.sh default_repo` to run the development containers.

Any changes you make, backend or frontend, will be reflected in the development instance.

Our pre-commit & pre-push hooks will run when you make a commit/push to check style, etc.

Now it's time to create a new branch, contribute code, and open a pull request!

## Troubleshoot

Here are some common problems. If another one comes up, please [open an issue](https://github.com/jospablo777/mage-ml/issues).

### Illegal instruction

If an `Illegal instruction` error is received, or Docker containers exit instantly with `code 132`, it means your machine is using an older architecture that does not support certain instructions called from the (Python) dependencies. Please either try again on another machine, or manually setup the server, start it in verbose mode to see which package caused the error, and look up for alternatives.

List of builds:
- `polars` -> [`polars-lts-cpu`](https://pypi.org/project/polars-lts-cpu/)

### Windows

MageML has no Windows packages. Use WSL 2 and follow the Linux steps inside it.

### ModuleNotFoundError: No module named 'x'

If there were added new libraries you should manually handle new dependencies. It can be done in 2 ways:

1. `docker-compose build` from project root will fully rebuild an image with new dependencies - it can take lots of time
2. Add the dependency to the project requirements. Container startup checks it against the locked runtime constraints and stops if installation fails.

## Monaco Editor features

If you want to exclude a feature from the WebPack build,
you can do so by modifying the WebPack configuration:

```js
config.plugins.push(
  new MonacoWebpackPlugin({
    features: ['!anchorSelect'],
  }),
);
```

### Features

Get list of features:

```tsx
import metadata from 'monaco-editor/esm/metadata';
console.log(metadata.features);
```

```
anchorSelect
bracketMatching
browser
caretOperations
clipboard
codeAction
codeEditor
codelens
colorPicker
comment
contextmenu
cursorUndo
diffEditor
diffEditorBreadcrumbs
dnd
documentSymbols
dropOrPasteInto
find
folding
fontZoom
format
gotoError
gotoLine
gotoSymbol
hover
iPadShowKeyboard
inPlaceReplace
indentation
inlayHints
inlineCompletions
inlineEdit
inlineProgress
inspectTokens
lineSelection
linesOperations
linkedEditing
links
longLinesHelper
multicursor
parameterHints
quickCommand
quickHelp
quickOutline
readOnlyMessage
referenceSearch
rename
sectionHeaders
semanticTokens
smartSelect
snippet
stickyScroll
suggest
toggleHighContrast
toggleTabFocusMode
tokenization
unicodeHighlighter
unusualLineTerminators
wordHighlighter
wordOperations
wordPartOperations
```

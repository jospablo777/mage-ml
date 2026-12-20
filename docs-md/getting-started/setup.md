# Quickstart

*Install MageML and run your first pipeline.*

## Get MageML

MageML installs from PyPI, with prebuilt packages for Python 3.12 to 3.14 on Linux (x86_64
and arm64) and macOS on Apple silicon. On Windows, use WSL 2. Releases are tested on 3.12
and 3.14; on 3.14 the `all` extra builds one package from source (faster-fifo), which needs
a C compiler. The install
needs no Rust or compiler; Rust and R are needed only to run Rust or R blocks (see
[Rust setup](../guides/blocks/rust-setup.md) and [R setup](../guides/blocks/r-setup.md)).

We recommend [uv](https://docs.astral.sh/uv/getting-started/installation/), which installs
Python if it is missing and locks every version. pip works too.

What to install:

| You want to | Install |
| --- | --- |
| Build and run pipelines (Python, SQL, R, Rust blocks) | `mage-ml` |
| Data integration pipelines (sources and destinations) | `mage-ml[integrations]`: adds the Rust engine that runs the [engine connectors](../data-integrations/overview.md#connector-extras) |
| Export pipelines as services, stream services, faster scheduled runs | `mage-ml[services]`: adds the Rust engine (`mageml-engine`) |
| A database or cloud connector in your blocks | its extra, such as `mage-ml[postgres]` ([all extras](#install-optional-dependencies)) |

The engine (`mageml-engine`) has wheels for Linux x86_64 and arm64 and macOS on Apple
silicon. Elsewhere, MageML runs without it: pipelines, blocks and the editor work, and
data integration pipelines need the engine.

> [!NOTE]
> `pip install mage-ai`, `conda install mage-ai` and the `mageai/mageai` image install
> upstream Mage, not MageML.

<details><summary>In a uv project (recommended)</summary>

**1. Create a project folder and add MageML**

```bash
uv init --python 3.12 my-pipelines
cd my-pipelines
uv add mage-ml
```
`uv add` records MageML in `pyproject.toml` and locks every version in `uv.lock`, so the environment is the same on every machine that runs
`uv sync`.

**2. Start the server**

```bash
uv run mage start my_project
```
The first start creates the MageML project `my_project`.

**3. Open MageML**

Open http://localhost:6789 in your browser.

Add the packages your blocks use with `uv add`, for example `uv add scikit-learn`, and
connectors as extras: `uv add "mage-ml[postgres,duckdb]"`. To update MageML:

```bash
uv lock --upgrade-package mage-ml
uv sync
```

Read the release notes before upgrading across a minor version: 0.9.0's
[upgrade notes](https://github.com/jospablo777/mage-ml/releases/tag/v0.9.0) list what
changes for a project upgraded from 0.8.

</details>

<details><summary>In pyproject.toml</summary>

To add MageML to a project you already manage with uv, write it in `pyproject.toml`:

```toml
[project]
name = "my-pipelines"
version = "0.1.0"
requires-python = ">=3.12,<3.15"
dependencies = [
    "mage-ml[postgres]==0.9.6",
]
```

Then install and start:

```bash
uv sync
uv run mage start my_project
```

A project made before 0.5.0 may still name MageML's own index under
`[[tool.uv.index]]`; it has the same files and can stay or go.

</details>

<details><summary>As a command (uv tool)</summary>

To have the `mage` command available everywhere, in an environment of its own:

```bash
uv tool install mage-ml
mage start my_project
```

Add the packages your blocks use with `--with`, for example
`uv tool install mage-ml --with scikit-learn`,
and update with `uv tool upgrade mage-ml`. For projects with many block packages, a uv
project keeps them in one locked list.

</details>

<details><summary>Without installing (uvx)</summary>

To try MageML once, without installing it:

```bash
uvx --from mage-ml mage start my_project
```

uv keeps the packages in its cache, so the next run starts quickly.

</details>

<details><summary>Into an existing environment (uv pip)</summary>

To add MageML to a Python 3.12 to 3.14 environment you already use:

```bash
uv venv --python 3.12
uv pip install mage-ml
.venv/bin/mage start my_project
```

Add the packages your blocks use with `uv pip install <package>`.

</details>

<details><summary>With pip</summary>

```bash
python3.12 -m venv .venv
.venv/bin/python -m pip install mage-ml
.venv/bin/mage start my_project
```

For data integration pipelines, install `"mage-ml[integrations]"`, and a Python
connector's own extra when it has one (`"mage-integrations[snowflake]"`; see
[Connector extras](../data-integrations/overview.md#connector-extras)). To pin MageML's own
packages to a release's files and their SHA-256 hashes, install from its requirements
file: `-r https://jospablo777.github.io/mage-ml/install/v0.9.6/base.txt` (or
`integrations.txt`), with extras next to it: `-r .../base.txt "mage-ml[postgres]"`.

</details>

<details><summary>Docker</summary>

MageML has no published image. Build one in either of two ways.

### A small image from PyPI

This image has MageML and Python only, about 1.3 GB. Write this `Dockerfile` in an
empty folder:

```dockerfile
FROM python:3.12-slim
COPY --from=ghcr.io/astral-sh/uv:0.11 /uv /usr/local/bin/uv
RUN uv pip install --system --no-cache "mage-ml==0.9.6"
WORKDIR /home/src
EXPOSE 6789
CMD ["mage", "start", "my_project", "--host", "0.0.0.0"]
```

Then build it and start a project in the current folder:

```bash
docker build -t mageml .
docker run -it -p 6789:6789 -v "$(pwd)":/home/src mageml
```

Add extras or block packages to the `uv pip install` line, for example
`"mage-ml[postgres]==0.9.6" scikit-learn`.

### The full image from the repository

The repository's Dockerfile adds R, rv and the Rust toolchain for R and Rust blocks,
and the `all` and `integrations-all` extras. Be sure
[Docker](https://docs.docker.com/engine/install/) is installed, then build it:

```bash
git clone https://github.com/jospablo777/mage-ml.git
cd mage-ml
docker build -t mageml .
```

Start a project with the full image: create a folder for your project, change
directory into it, and run:

```bash
docker run -it -p 6789:6789 -v $(pwd):/home/src mageml /app/run_app.sh mage start [project_name]
```
```bash
docker run -it -p 6789:6789 -v "%cd%:/home/src" mageml /app/run_app.sh mage start [project_name]
```

```bash
docker run -it -p 6789:6789 -v ${PWD}:/home/src mageml /app/run_app.sh mage start [project_name]
```

Once the server is running, open `http://localhost:6789` in your browser. On a cloud
VM, use its external IP address with the port, such as `123.456.78:6789`.

### What's happening?

`docker run` starts a container from the `mageml` image. The `-v` option mounts the
current folder at `/home/src` in the container, so the project files stay on your
machine. `/app/run_app.sh` runs the command that follows it.

</details>

<details><summary>From source</summary>

To change MageML itself, install it from a clone of the repository. Install
[Git](https://git-scm.com/book/en/v2/Getting-Started-Installing-Git),
[uv](https://docs.astral.sh/uv/getting-started/installation/) and Rust with
[rustup](https://rustup.rs): the install compiles `column-atlas-native`, a package of
the repository. This is also the way to install on platforms without a prebuilt
package, such as macOS on Intel.

```bash
git clone https://github.com/jospablo777/mage-ml.git
cd mage-ml
uv sync --locked --no-default-groups --extra postgres
uv run --no-sync mage start my_project
```

Select more extras with `--extra`. A later `uv sync` removes the extras you leave out,
so list them all, or use `uv run --no-sync` in an environment already synchronized.
See [the development guide](https://github.com/jospablo777/mage-ml/blob/main/README_dev.md)
for tests and frontend development.

</details>

<details><summary>Kubernetes</summary>

**1. Start a Kubernetes cluster locally**

[Enable Kubernetes](https://docs.docker.com/desktop/kubernetes/#enable-kubernetes) in Docker Desktop to start a Kubernetes cluster locally. Other options for starting a Kubernetes cluster locally are [Kind](https://kind.sigs.k8s.io/docs/user/quick-start/) and [Minikube](https://minikube.sigs.k8s.io/docs/start/)

**2. Download and update the Kubernetes config file**

Download the Kubernetes config file [here](https://github.com/jospablo777/mage-ml/blob/main/kube/app.yaml).
Set `image` to an image built from the repository's Dockerfile that your cluster
can pull, and replace `/path/to/mage_project` with the path where you want to store
your projects.

**3. Run MageML in the Kubernetes cluster**

Install the command line tool, [kubectl](https://kubernetes.io/docs/tasks/tools/#kubectl), if you haven't already.
Run the command `kubectl create -f kube/app.yaml` to run MageML in a Kubernetes pod. You can check the pod status with command `kubectl get pods -o wide`.
Set up port forwarding with command `kubectl port-forward mage-server 6789:6789`.

**4. Open MageML**

Open http://localhost:6789 in your browser.

</details>

### Check a download

In releases after 0.4.0, each wheel a release builds carries a signed attestation of the
workflow run and commit that built it, and the release lists the packages each wheel ships
as CycloneDX SBOMs: `mage-ml-X.Y.Z.cdx.json` and `mage-ml-X.Y.Z-all-extras.cdx.json`,
and one per platform for the engine and ColumnAtlas
(`mageml-engine-X.Y.Z-linux-x86_64.cdx.json`). With the GitHub CLI:

```bash
gh release download vX.Y.Z --repo jospablo777/mage-ml --pattern 'mage_ml-*.whl'
gh attestation verify mage_ml-X.Y.Z-py3-none-any.whl --repo jospablo777/mage-ml
```

A wheel changed after the build, or built anywhere else, fails the check.

## Default login credentials

User authentication is on by default. When you first start MageML on your machine
(`localhost`), the default login credentials are:

| Field     | Value        |
|-----------|--------------|
| Email  | `admin@admin.com`      |
| Password  | `admin`      |

A server other machines can reach (in a container, or started with `--host 0.0.0.0`)
creates its owner with a random password instead. The server's log shows it once at the
first start, and it is kept in `secrets/initial_owner_password` in the data folder
(`~/.mage_data` by default), readable by the server's user only:

```bash
docker logs mageml 2>&1 | grep "created with the password"
```

Sign in with it and change it in **Settings > Workspace > Users**. The
`DEFAULT_OWNER_EMAIL`, `DEFAULT_OWNER_USERNAME` and `DEFAULT_OWNER_PASSWORD` environment
variables set other credentials for this first user, on any server.

## Who can reach the server

`mage start` answers on this machine only (`localhost`), so a laptop install is not
reachable from its network. To open MageML from other machines, such as a VM you reach
over the network, start it with `--host 0.0.0.0` or set `MAGE_LISTEN_ADDRESS=0.0.0.0`.
In a container, MageML answers on every interface of the container, and the published
ports (`-p 6789:6789`, a Kubernetes Service) decide who reaches it. Change the default
password before you open the server to a network.

> [!WARNING]
> After logging in for the first time, change the default password or create new user
> accounts for your team. Until you do, the server logs a warning at every start. See
> [User authentication](../production/authentication/overview.md).

## Run your first pipeline

Open a browser to `http://localhost:6789`. From the pipelines page, select `example_pipeline` and open the notebook view by selecting `Edit pipeline` from the left side nav.

<p align="center">
<img src="https://mage-ai.github.io/assets/quickstart/open-pipeline.gif" />
</p>

Select the first block by clicking it and select the "play" icon in the top right to run the block. The block loads data from a dataset.

<details><summary>What's a block?</summary>

A block is a file of code (Python, SQL, R or Rust) that does one step of a pipeline, such
as loading, transforming or exporting data. A block's output is passed to the blocks that
depend on it.

</details>

Do the same for the following blocks in the pipeline to transform and export the data.

## Install optional dependencies

MageML's connectors and add-ons are extras of the `mage-ml` package. Put them in brackets:

```bash
uv add "mage-ml[postgres,s3,dbt]"
```
```toml
dependencies = [
    "mage-ml[postgres,s3,dbt]==0.9.6",
]
```
```bash
uv tool install "mage-ml[postgres,s3,dbt]"
```
```bash
uv pip install "mage-ml[postgres,s3,dbt]"
```
```bash
python -m pip install "mage-ml[postgres,s3,dbt]"
```
```bash
uv sync --locked --no-default-groups --extra postgres --extra s3 --extra dbt
```

| Extra | Description |
| --- | --- |
| `all` | the dependency profile of the container image |
| `integrations` | data integration pipelines: the Rust engine, which runs the PostgreSQL, MySQL, SQL Server, MongoDB, API, S3, GCS, Azure Blob Storage, DynamoDB and SFTP sources and the PostgreSQL, MySQL, SQL Server, Amplitude, ClickHouse, S3, GCS, Kafka, Delta Lake, MongoDB, Elasticsearch, OpenSearch and Trino destinations, and `mage-integrations` for the other connectors |
| `integrations-all` | `integrations` and every Python connector's libraries (`mage-integrations[all]`) |
| `singer-python` | from 0.7.0: the Python programs of the engine's connectors, an opt-in fallback ([details](../data-integrations/overview.md#the-python-fallback)) |
| `services` | the Rust engine: exported pipeline services, stream services, and scheduled runs in warm workers |
| `airtable` | Airtable |
| `azure` | Azure packages |
| `bigquery` | BigQuery |
| `chroma` | Chroma |
| `clickhouse` | ClickHouse |
| `db2` | IBM Db2 |
| `dbt` | dbt Core and adapters |
| `druid` | Apache Druid |
| `duckdb` | DuckDB |
| `geo` | GeoPandas |
| `google-cloud-storage` | Google Cloud Storage and Google Sheets |
| `great-expectations` | Great Expectations for block tests |
| `hdf5` | HDF5 files (PyTables: read only files you trust, GHSA-3r7g-mq96-7hhc has no fixed release; each read says so in the block's output) |
| `ibm` | IBM Cloud's native drivers: `db2` and `ibm-mq` (Object Storage, Event Streams, Cloud Databases and Secrets Manager need no extra) |
| `ibm-mq` | IBM MQ |
| `k8s` | the Kubernetes client, for blocks run as Kubernetes Jobs |
| `mlflow` | the MLflow tracking client |
| `mongodb` | MongoDB |
| `mssql` | SQL Server through pymssql, the default; no Microsoft software |
| `mssql-odbc` | SQL Server through pyodbc, for machines that have an ODBC driver |
| `mysql` | MySQL |
| `oracle` | OracleDB |
| `pinot` | Apache Pinot |
| `pointblank` | Pointblank data validation |
| `postgres` | PostgreSQL |
| `qdrant` | Qdrant and sentence-transformers |
| `r` | nothing to install from Python: R blocks need R and rv ([R setup](../guides/blocks/r-setup.md)) |
| `redshift` | Redshift |
| `rust` | nothing to install from Python: Rust blocks need cargo ([Rust setup](../guides/blocks/rust-setup.md)) |
| `s3` | S3 |
| `snowflake` | Snowflake |
| `spark` | Spark (EMR) |
| `spark-connect` | PySpark with Spark Connect (about 400 MB, not in `all`) |
| `streaming` | streaming pipelines |
| `trino` | Trino |

The image built from the repository's Dockerfile includes the `all` and `integrations-all`
extras. To add other Python packages to a project, see
[Install dependencies](install-dependencies.md).

## Next steps

Build [a pipeline in Python, Rust and R](polyglot-pipeline.md), or go to the
[tutorials](../guides/overview.md) to learn how to build your own pipelines.

To connect to a database running in Docker, see this
[guide](../development/docker/connecting-a-database.md).

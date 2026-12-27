"""
Pipeline environments: the Python blocks of a pipeline that declares an environment run
in their own virtual environment, with the packages its requirements file lists, instead
of Mage's. Pipelines that need different versions of a library no longer share one set
of packages.

    # pipelines/<uuid>/metadata.yaml
    environment:
      requirements: requirements.txt   # relative to the pipeline's folder
      python: '3.12'                    # optional; the server's version by default

A Python worker is a named environment a block selects: a uv project in
`python_workers/<alias>/` (pyproject.toml and uv.lock, in Git). A block's configuration
names it (`python_worker: feast`), or the pipeline does for its blocks
(`environment: {worker: feast}`); `python_worker: mage` runs a block in MageML's own
Python. A worker is prepared before runs use it (`mage workers prepare`), with
`uv sync --locked`, so a run never installs packages; a block whose worker is not
prepared fails with what to do.

uv builds the environment once per set of inputs: a hash of the Python version, the
requirements, the versions of the packages that pass tables between Mage and the block
(pandas, pyarrow, Polars and NumPy, pinned to Mage's unless the requirements name them),
the platform and uv's version names its directory. The build goes to a staging
directory, under a file lock, and is renamed into place when complete, so a crashed
build is never used and two processes never build the same environment.

A block runs as the pipeline services' worker runs it (mage_ai/pipeline_services/
runtime/worker.py): its file runs in the environment's interpreter with Mage's
decorators, its upstream outputs and variables come in as Arrow, JSON or pickle files,
its outputs and test results go back the same way and Mage stores them as for any
block. Everything the block prints reaches its logs as it runs.

The package, lowest layer first (a module imports only from the ones above it
in this list):

    base           What the rest shares
    workers        Named Python workers
    builds         Building environments with uv
    prepares       Prepares in the background, one at a time per project, and waiting for
                   them
    manage         Changing workers
    runs           Running a block in an environment's interpreter, as the pipeline
                   services' worker runs it
"""
# Helpers python_workers, the CLI and the export call through this package.
from .base import (  # noqa: F401
    BUILD_TIMEOUT_SECONDS,
    BUILTIN_WORKERS,
    ENVIRONMENTS_DIR_ENV,
    EXCHANGE_PACKAGES,
    MARKER,
    SUPPORTED_BLOCK_TYPES,
    WORKER,
    WORKERS_DIR,
    Environment,
    NamedWorker,
    PipelineEnvironmentError,
    _requirement_name,
    _uv,
    environments_dir,
    format_bytes,
    logger,
    normalized_alias,
    parse_bytes,
    plain,
    uv_env,
)
from .builds import _run  # noqa: F401
from .builds import (  # noqa: F401
    KEPT_ENVIRONMENTS,
    ensure,
    environment_for,
    pipeline_environment,
    prepare,
)
from .manage import (  # noqa: F401
    WORKER_TEMPLATES,
    _offline,
    _resolver_reason,
    assign_worker,
    combine_check,
    combine_into,
    describe_workers,
    new_worker,
)
from .prepares import (  # noqa: F401
    prepare_job,
    start_prepare,
    wait_for_prepare,
    wait_for_prepares,
)
from .runs import (  # noqa: F401
    dynamic_block_problem,
    run_block,
)
from .workers import (  # noqa: F401
    _folder_alias,
    _scan_workers,
    block_worker,
    broken_workers,
    check_workers,
    environment_bytes,
    named_workers,
    not_prepared,
    worker_selection,
)

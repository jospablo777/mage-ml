"""
Pipeline compilation: checks and builds what a production run of the pipeline needs, in
every language, ahead of the run.

- Python blocks: a syntax check, and a warning for a block without its decorated function.
- R blocks: a parse check, and the R environment and packages they run with.
- Rust blocks: the binaries a run builds on demand: a chain of Rust blocks the first time
  a run plans it, a block the first time it runs alone (block/plans.py, rust/build.py).

SQL blocks are left as they are: their queries run in the database, which checks them.
Consecutive DuckDB SQL blocks of a stage chain in a production run (block/plans.py): the
summary lists those chains and the SQL blocks that stay out of them, with the reason.

It starts on its own when a pipeline or one of its blocks is saved (request), and from
the Compile button (start). Builds are cached, so compiling a compiled pipeline takes a
moment. A run does not wait for it: a run still builds whatever is missing.

The Rust units mirror a fused run: in each stage, consecutive Rust blocks form a chain
until a block whose own output is needed (plans.output_needed) or another connection
profile.

The package, lowest layer first (a module imports only from the ones above it
in this list):

    base           What the rest shares
    python_checks  Python blocks
    r_checks       R blocks
    records        What a compilation compiled
    summary        The Compile panel's summary
    jobs           Compiling a unit, compilations in the background, and requests from
                   editors and active pipelines
"""
# Helpers planning.py reads blocks through.
from .base import (  # noqa: F401
    COMPILED_LANGUAGES,
    DEBOUNCE_SECONDS,
    DECORATED_TYPES,
    DONE_STATES,
    SKIPPED_TYPES,
    Compilation,
    CompileError,
    Unit,
    _code,
    _rust_tests,
    code_blocks,
    compiled_blocks,
    units_for,
)
from .jobs import (  # noqa: F401
    compile_active_pipelines,
    latest,
    request,
    request_for,
    start,
    status,
)
from .records import (  # noqa: F401
    code_fingerprint,
    environment_fingerprint,
    fingerprint,
    last_compiled,
)
from .summary import (  # noqa: F401
    summary_for,
)

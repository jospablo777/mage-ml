# Imports: keep data libraries out of the scheduler

The scheduler, the server and the CLI import the Block model, the variable code and the
JSON encoder of every logger, and scheduling uses none of pandas, Polars, NumPy, pyarrow,
SciPy or joblib. Importing them at the top of those modules loaded them into every one of those processes.
After 0.7.0 they are imported where they are used, and a test keeps it that way.

Measured on one project, 45 s after `mage start`, physical footprint (vmmap), two runs each
within 2 MB:

| | 0.7.0 | Data libraries out | Monitoring out too |
| --- | --- | --- | --- |
| Scheduler process | 213 MB | 146 MB | 132.5 MB |
| Server process | 232 MB | 170 MB | 153 MB |
| Importing the scheduler's entry | 0.87 to 1.00 s | 0.51 to 0.63 s | |

## In a module the scheduler imports

- Use `mage_ai.shared.loaded`:
  - `pd = lazy_module('pandas')` in place of `import pandas as pd`. pandas is imported
    when `pd.<name>` is first used. Writes go to the real module, so
    `mock.patch.object(module.pd, ...)` works as before.
  - `is_pandas_frame(value)`, `is_polars_frame`, `is_pandas_series`, `is_polars_series`,
    `is_numpy_array`, `is_csr_matrix` for type checks on any value, as the encoder does.
    They look the library up in `sys.modules`: a value cannot be a pandas DataFrame if
    pandas was never imported, so they import nothing.
  - `loaded('numpy')`: the module if it is imported already, else None.
- Add `from __future__ import annotations` so signatures do not touch the proxy. Not in a
  module that defines a `BaseDataClass`: it reads field types at runtime. There, quote the
  function annotations that name pandas or Polars.
- Nothing at module level may use a proxy's attributes: no dtype maps, no
  `frozenset([None, np.nan])`, no `Union[pd.DataFrame, ...]` alias. Build them on first use
  (`functools.lru_cache`, a module `__getattr__`), or write the type as a string.
- `import joblib` imports NumPy too.
- Monitoring is imported only when it is on: `import sentry_sdk` inside `if SENTRY_DSN:`,
  New Relic through `mage_ai.services.newrelic` (`background_task` wraps only when
  `ENABLE_NEW_RELIC` is set). Imported always, they added about 30 MB (New Relic brings
  grpc). The same test checks them.

## Checking

`mage_ai/tests/shared/test_loaded.py` imports the scheduler's entry and the Block model in
a new process and fails if any data library is loaded. To find what pulled one in:

```bash
uv run python -X importtime -c "import mage_ai.server.scheduler_manager" 2>&1 \
  | grep -B1 -E '\| +pandas$'
```

The line after a library in that output is the module that imported it. A proxy that is
used too early shows up as `mage_ai/shared/loaded.py` importing it; run with a breakpoint
in `_LazyModule.__getattr__` to see the caller.

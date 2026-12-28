"""
Loads the libraries a `mage run` needs before its first block starts, so no block is charged
for them. Right after an installation they can take many seconds (macOS checks each new
library the first time a program opens it), and every block that ran then showed the same
long time, whatever it did (F-49).
"""
import importlib
import importlib.util
import re
import threading
import time
from typing import Dict, List

from mage_ai.data_preparation import environment_variables

# What each library in a block's code makes the run load: MageML stores a table of any of
# the first three with pandas and PyArrow.
_LOADS: Dict[str, List[str]] = {
    'pandas': ['pandas', 'pyarrow'],
    'polars': ['polars', 'pandas', 'pyarrow'],
    'pyarrow': ['pyarrow', 'pandas'],
    'duckdb': ['duckdb'],
    'numpy': ['numpy'],
    'scipy': ['scipy'],
    'sklearn': ['sklearn'],
}
_IMPORT = re.compile(rf'^[ \t]*(?:import|from)[ \t]+({"|".join(_LOADS)})\b', re.MULTILINE)
# A block that sets a variable such as POLARS_MAX_THREADS does it before its own import.
_SETS_VARIABLES = re.compile(
    r'\benviron\s*(?:\[[^\]]*\]\s*=(?!=)|\.\s*(?:update|setdefault)\b)|\b(?:putenv|load_dotenv)\b')
# When a load is long enough to say what the run is waiting for.
NOTICE_SECONDS = 1.0


def libraries_of(blocks: List) -> List[str]:
    """The libraries to load for the blocks' code that runs in this process: none when a
    block changes the environment, which a library may read when it loads."""
    from mage_ai.data_preparation.models.constants import BlockLanguage

    found: List[str] = []
    for block in blocks:
        if block.language != BlockLanguage.PYTHON:
            continue
        code = block.content or ''
        if _SETS_VARIABLES.search(code):
            return []
        names = [name for match in _IMPORT.findall(code) for name in _LOADS[match]]
        # A block in a worker loads its libraries in the worker's process.
        if names and block._pipeline_environment() is None:
            found += names
    return list(dict.fromkeys(found))


def load_libraries(pipeline, blocks: List) -> None:
    """Imports them with the variables of the pipeline's env, as a block does. A library that
    does not import is left to the block that needs it, which says so."""
    try:
        names = [n for n in libraries_of(blocks) if importlib.util.find_spec(n) is not None]
    except Exception:
        return
    if not names:
        return
    started = time.monotonic()
    notice = threading.Timer(NOTICE_SECONDS, print, args=[
        f'Loading {", ".join(names)}. This is slow only the first time after an installation.'])
    notice.daemon = True
    notice.start()
    try:
        with environment_variables.applied(pipeline):
            for name in names:
                try:
                    importlib.import_module(name)
                except Exception:
                    continue
    finally:
        notice.cancel()
    seconds = time.monotonic() - started
    if seconds >= NOTICE_SECONDS:
        print(f'Loaded the libraries in {seconds:.1f} s.')

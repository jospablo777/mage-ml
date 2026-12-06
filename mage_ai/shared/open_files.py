"""
The server's limit of open files. ULIMIT_NO_FILE was applied only by the Docker image's start
script, so `mage start` after a pip install kept the shell's limit (256 by default on macOS)
and failed with "Too many open files" under load (I-904). The server raises its own soft
limit at start: to ULIMIT_NO_FILE when set, else to at least DEFAULT_OPEN_FILES, never above
the hard limit and never lower than it was. Kernels and workers it starts inherit it.
"""
import os
from typing import Mapping, Optional, Tuple

DEFAULT_OPEN_FILES = 4096
# macOS refuses a soft limit above OPEN_MAX even when the hard limit is unlimited.
MACOS_OPEN_MAX = 10240


def raise_open_files_limit(
    environ: Mapping[str, str] = os.environ,
) -> Optional[Tuple[int, int]]:
    """(the soft limit before, after); None where there is no such limit (Windows)."""
    try:
        import resource
    except ImportError:
        return None

    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    wanted = DEFAULT_OPEN_FILES
    text = (environ.get('ULIMIT_NO_FILE') or '').strip()
    if text:
        try:
            wanted = int(text)
        except ValueError:
            print(f'[WARNING] ULIMIT_NO_FILE is {text!r}, not a number: the limit of open '
                  f'files stays {soft}.')
            return soft, soft
    if hard != resource.RLIM_INFINITY:
        wanted = min(wanted, hard)
    if soft == resource.RLIM_INFINITY or wanted <= soft:
        return soft, soft
    for attempt in (wanted, min(wanted, MACOS_OPEN_MAX)):
        try:
            resource.setrlimit(resource.RLIMIT_NOFILE, (attempt, hard))
            return soft, attempt
        except (OSError, ValueError):
            continue
    print(f'[WARNING] The limit of open files could not be raised from {soft} to {wanted}.')
    return soft, soft

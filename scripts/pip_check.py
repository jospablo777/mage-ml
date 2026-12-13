"""
`uv pip check`, accepting one known gap: the orjson that the lock leaves out.

orjson has unpatched critical advisories (PYSEC-2026-4403 to 4406, L-042). The lock
excludes it (`exclude-dependencies` in pyproject.toml) and the extras that need it install
meteorjson's shim, which makes `import orjson` load the fork. shiny, trino and chromadb
still declare orjson, so `uv pip check` reports it missing. This passes that report when
the shim is installed, and fails on anything else uv reports.

    python scripts/pip_check.py --python /opt/mage/bin/python
    python scripts/pip_check.py --system

The arguments go to `uv pip check` and `uv pip show` as given.
"""
import re
import subprocess
import sys
from typing import List

# The only report this accepts, with the shim installed.
MISSING_ORJSON = re.compile(
    r"^The package `[^`]+` requires `orjson\b[^`]*`, but it's not installed$",
)
SHIM = 'meteorjson-orjson'


def problems(output: str, shim_installed: bool) -> List[str]:
    """The lines of `uv pip check` output that make the check fail."""
    found = [line.strip() for line in output.splitlines()
             if line.strip().startswith('The package ')]
    if shim_installed:
        found = [line for line in found if not MISSING_ORJSON.match(line)]
    return found


def main(arguments: List[str]) -> int:
    check = subprocess.run(['uv', 'pip', 'check', *arguments],
                           capture_output=True, text=True)
    output = check.stdout + check.stderr
    print(output, end='')
    if check.returncode == 0:
        return 0
    shim = subprocess.run(['uv', 'pip', 'show', SHIM, *arguments],
                          capture_output=True, text=True)
    found = problems(output, shim.returncode == 0)
    if found or 'incompatibilit' not in output:
        # Anything else, or uv itself failed.
        return check.returncode or 1
    print(f'Accepted: orjson is left out on purpose and {SHIM} stands in for it.')
    return 0


if __name__ == '__main__':
    sys.exit(main(sys.argv[1:]))

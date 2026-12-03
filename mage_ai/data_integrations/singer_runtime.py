"""
Which program runs a Singer source or destination (ADR-0050). A connector the engine has runs
on the engine only: its Python program was removed once the engine's matched it (Rust only, no
overlap). Every other connector runs on its Python program. Both take the same flags and read
and write the same files, so the caller only swaps the command's head.
"""
import functools
import os
import subprocess
from typing import List, Optional, Tuple

from mage_ai.data_preparation.models.constants import PYTHON_COMMAND


class SingerRuntimeError(RuntimeError):
    pass


@functools.lru_cache(maxsize=None)
def _engine() -> Optional[str]:
    from mage_ai.pipeline_services import engine

    path = engine.installed_engine_path()
    return str(path) if path else None


@functools.lru_cache(maxsize=None)
def engine_connectors(binary: str, role: str) -> Tuple[str, ...]:
    """The connectors an engine has for a role; none for an engine without Singer programs."""
    try:
        result = subprocess.run(
            [binary, 'singer', role, 'list'], capture_output=True, text=True, timeout=30,
        )
    except (OSError, subprocess.SubprocessError):
        return ()
    if result.returncode != 0:
        return ()
    return tuple(line.strip() for line in result.stdout.splitlines() if line.strip())


# MageML's connectors that run on the engine. Their folders keep README and templates, which
# the editor reads.
ENGINE_ONLY = {
    'destination': ('amazon_s3', 'clickhouse', 'delta_lake_azure', 'delta_lake_s3',
                    'google_cloud_storage', 'kafka', 'mysql', 'postgresql'),
    'source': ('mysql', 'postgresql'),
}


def engine_only(role: str, uuid: str) -> bool:
    return uuid in ENGINE_ONLY.get(role, ())


def is_engine(command: List[str]) -> bool:
    return len(command) >= 2 and command[1] == 'singer'


def program(role: str, uuid: str, module_file_path: str,
            standard_module_file_path: Optional[str] = None) -> List[str]:
    """
    The command's head for a Singer program: [engine, 'singer', role, uuid] for a connector
    the engine runs, [python, module_file_path] for the others. A module other than MageML's
    own (a project's custom connector) always runs as it is.
    """
    custom = (standard_module_file_path is not None and module_file_path
              and os.path.abspath(module_file_path) != os.path.abspath(standard_module_file_path))
    if engine_only(role, uuid) and not custom:
        return _engine_program(role, uuid)
    return [PYTHON_COMMAND, module_file_path]


def _engine_program(role: str, uuid: str) -> List[str]:
    """The engine's program for a connector, or why it cannot run."""
    binary = _engine()
    if binary is None:
        raise SingerRuntimeError(
            f'The {uuid} {role} runs on the engine, which is not installed: '
            'uv pip install "mage-ml[integrations]" (Linux x86_64 and aarch64, macOS on Apple '
            'silicon), or set MAGE_ENGINE_PATH to a mage-service binary.'
        )
    if uuid not in engine_connectors(binary, role):
        available = ', '.join(engine_connectors(binary, role)) or 'none'
        raise SingerRuntimeError(
            f'The {uuid} {role} runs on the engine, and the engine at {binary} does not '
            f'have it (it has: {available}); update it: uv pip install -U mageml-engine.'
        )
    return [binary, 'singer', role, uuid]


def command(role: str, uuid: str, module_file_path: str, arguments: List[str]) -> List[str]:
    """The whole command for a Singer program run with `arguments` (a sync, discovery, a
    connection test, a count, a sample, a truncation)."""
    return [*program(role, uuid, module_file_path), *arguments]

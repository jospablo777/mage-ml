"""
Which program runs a Singer source or destination (ADR-0050): the engine's Rust program when
it has the connector, MageML's Python program otherwise. Both take the same flags and read and
write the same files, so the caller only swaps the command's head.

MAGE_SINGER_RUNTIME: auto (the default: Rust when an installed engine has the connector),
rust (the engine's program or an error that says what is missing), or python.
"""
import functools
import os
import subprocess
from typing import List, Optional, Tuple

from mage_ai.data_preparation.models.constants import PYTHON_COMMAND

RUNTIME_ENV = 'MAGE_SINGER_RUNTIME'
RUNTIMES = ('auto', 'rust', 'python')


class SingerRuntimeError(RuntimeError):
    pass


def runtime() -> str:
    value = (os.getenv(RUNTIME_ENV) or 'auto').strip().lower()
    if value not in RUNTIMES:
        raise SingerRuntimeError(
            f'{RUNTIME_ENV} is {value!r}; use auto, rust or python.'
        )
    return value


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


def needs_python(stream: Optional[dict], config: Optional[dict] = None) -> Optional[str]:
    """
    Why a source stream (or its source's config) runs on the Python program whatever the
    runtime: None if not.
    """
    if isinstance(config, dict):
        if config.get('connection_method') == 'ssh_tunnel':
            return 'connection_method ssh_tunnel opens the tunnel in Python'
        for key in ('stream_maps', 'add_record_metadata', 'datetime_error_treatment'):
            if config.get(key):
                return f'{key} is read by the Python program'
        url = config.get('sqlalchemy_url')
        if isinstance(url, str) and url:
            scheme, _, rest = url.partition('://')
            options = [o for o in rest.partition('?')[2].split('&') if o]
            if scheme not in ('clickhouse+http', 'clickhouse+https'):
                return f'{scheme} URLs are spoken by the Python client'
            if any(o not in ('protocol=http', 'protocol=https') for o in options):
                return 'the sqlalchemy_url options are read by the Python client'
    if not stream:
        return None
    if stream.get('replication_method') == 'LOG_BASED':
        return 'LOG_BASED streams read the write-ahead log, which the engine does not yet'
    return None


# MageML's connectors that run only on the engine: their Python programs were removed once
# the engine's matched them (ADR-0050, Rust only). Their folders keep README and templates.
ENGINE_ONLY = {
    'destination': ('amazon_s3', 'delta_lake_azure', 'delta_lake_s3', 'google_cloud_storage',
                    'kafka'),
    'source': (),
}


def engine_only(role: str, uuid: str) -> bool:
    return uuid in ENGINE_ONLY.get(role, ())


def is_engine(command: List[str]) -> bool:
    return len(command) >= 2 and command[1] == 'singer'


def program(role: str, uuid: str, module_file_path: str,
            standard_module_file_path: Optional[str] = None,
            python_only: Optional[str] = None) -> List[str]:
    """
    The command's head for a Singer program: [engine, 'singer', role, uuid] or
    [python, module_file_path]. A module other than MageML's own (a project's custom
    connector) always runs as it is, and so does a stream `python_only` names a reason for.
    """
    chosen = runtime()
    custom = (standard_module_file_path is not None and module_file_path
              and os.path.abspath(module_file_path) != os.path.abspath(standard_module_file_path))
    if engine_only(role, uuid) and not custom:
        return _engine_program(role, uuid, chosen, python_only)
    if chosen == 'python':
        return [PYTHON_COMMAND, module_file_path]
    binary = _engine()
    has = binary is not None and uuid in engine_connectors(binary, role)
    if has and not custom and not python_only:
        return [binary, 'singer', role, uuid]
    if chosen == 'rust':
        if python_only:
            reason = python_only
        elif custom:
            reason = f'{module_file_path} is a custom {role}, which runs as Python'
        elif binary is None:
            reason = ('no engine is installed: uv pip install "mage-ml[services]", or set '
                      'MAGE_ENGINE_PATH')
        else:
            available = ', '.join(engine_connectors(binary, role)) or 'none'
            reason = f'the engine at {binary} has no {role} {uuid} (it has: {available})'
        raise SingerRuntimeError(f'{RUNTIME_ENV}=rust: {reason}.')
    return [PYTHON_COMMAND, module_file_path]


def _engine_program(role: str, uuid: str, chosen: str, python_only: Optional[str]) -> List[str]:
    """The engine's program for a connector that has no other, or why it cannot run."""
    if chosen == 'python':
        raise SingerRuntimeError(
            f'{RUNTIME_ENV}=python: the {uuid} {role} runs on the engine only; unset it or '
            'set it to auto.'
        )
    if python_only:
        raise SingerRuntimeError(f'The {uuid} {role} runs on the engine, which cannot: '
                                 f'{python_only}.')
    binary = _engine()
    if binary is None:
        raise SingerRuntimeError(
            f'The {uuid} {role} runs on the engine, which is not installed: '
            'uv pip install "mage-ml[services]" (Linux x86_64 and aarch64, macOS on Apple '
            'silicon), or set MAGE_ENGINE_PATH to a mage-service binary.'
        )
    if uuid not in engine_connectors(binary, role):
        available = ', '.join(engine_connectors(binary, role)) or 'none'
        raise SingerRuntimeError(
            f'The {uuid} {role} runs on the engine, and the engine at {binary} does not '
            f'have it (it has: {available}); update it: uv pip install -U mageml-engine.'
        )
    return [binary, 'singer', role, uuid]


# The modes the engine's programs run besides a sync; the others run on Python.
ENGINE_MODES = {
    'source': ('--discover', '--discover_streams', '--test_connection', '--count_records',
               '--load_sample_data'),
    'destination': ('--test_connection', '--truncate_table'),
}
MODES = ('--discover', '--discover_streams', '--test_connection', '--count_records',
         '--load_sample_data', '--show_templates', '--truncate_table')


def command(role: str, uuid: str, module_file_path: str, arguments: List[str],
            python_only: Optional[str] = None) -> List[str]:
    """
    The whole command for a Singer program run with `arguments`: the engine's program when
    it has the connector and runs the mode the arguments ask for (discovery, a connection
    test), MageML's Python program otherwise.
    """
    modes = [a for a in arguments if a in MODES]
    if any(mode not in ENGINE_MODES[role] for mode in modes) and not engine_only(role, uuid):
        return [PYTHON_COMMAND, module_file_path, *arguments]
    if python_only is None and '--config_json' in arguments:
        import json

        try:
            config = json.loads(arguments[arguments.index('--config_json') + 1])
        except (IndexError, ValueError):
            config = None
        python_only = needs_python(None, config)
    return [*program(role, uuid, module_file_path, python_only=python_only), *arguments]

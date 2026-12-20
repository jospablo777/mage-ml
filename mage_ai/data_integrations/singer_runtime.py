"""
Which program runs a Singer source or destination (ADR-0050). A connector the engine has runs
on the engine. Its Python program is the opt-in fallback: installed with
`mage-ml[singer-python]` and chosen with `singer_runtime: python` in the connector's config,
or `MAGE_SINGER_RUNTIME=python` for every connector; a run never switches by itself. Every
other connector runs on its Python program. Both take the same flags and read and write the
same files, so the caller only swaps the command's head.
"""
import functools
import importlib.util
import os
import subprocess
from typing import Dict, List, Optional, Tuple

from mage_ai.data_preparation.models.constants import PYTHON_COMMAND


class SingerRuntimeError(RuntimeError):
    pass


# The server-wide choice; a connector's config key `singer_runtime` wins over it.
RUNTIME_ENV = 'MAGE_SINGER_RUNTIME'
RUNTIME_KEY = 'singer_runtime'
ENGINE = 'engine'
PYTHON = 'python'
# The extra that installs the Python programs' libraries.
FALLBACK_EXTRA = 'singer-python'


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
    'destination': ('amazon_s3', 'amplitude', 'clickhouse', 'delta_lake_azure', 'delta_lake_s3',
                    'elasticsearch', 'google_cloud_storage', 'kafka', 'mongodb', 'mssql',
                    'mysql', 'opensearch', 'postgresql', 'trino'),
    'source': ('amazon_s3', 'api', 'azure_blob_storage', 'clickhouse', 'dynamodb',
               'google_cloud_storage', 'mongodb', 'mssql', 'mysql', 'postgresql', 'sftp'),
}


# The extra of mage-integrations that installs a Python connector's libraries, and a module
# of them to look for. A connector not named needs only mage-integrations itself.
CONNECTOR_EXTRAS: Dict[Tuple[str, str], Tuple[str, str]] = {
    ('source', 'airtable'): ('airtable', 'pyairtable'),
    ('destination', 'airtable'): ('airtable', 'pyairtable'),
    ('source', 'bigquery'): ('bigquery', 'google.cloud.bigquery'),
    ('destination', 'bigquery'): ('bigquery', 'google.cloud.bigquery'),
    ('source', 'couchbase'): ('couchbase', 'couchbase'),
    ('source', 'doris'): ('doris', 'mysql.connector'),
    ('destination', 'doris'): ('doris', 'mysql.connector'),
    ('source', 'facebook_ads'): ('facebook-ads', 'facebook_business'),
    ('source', 'google_ads'): ('google-ads', 'google.ads.googleads'),
    ('source', 'google_analytics'): ('google-analytics', 'google.analytics.data_v1beta'),
    ('source', 'google_search_console'): ('google-search-console', 'googleapiclient'),
    ('source', 'google_sheets'): ('google-sheets', 'googleapiclient'),
    ('source', 'hubspot'): ('hubspot', 'attr'),
    ('source', 'oracledb'): ('oracledb', 'oracledb'),
    ('destination', 'oracledb'): ('oracledb', 'oracledb'),
    ('source', 'pipedrive'): ('pipedrive', 'pendulum'),
    ('source', 'postmark'): ('postmark', 'httpx'),
    ('source', 'redshift'): ('redshift', 'redshift_connector'),
    ('destination', 'redshift'): ('redshift', 'redshift_connector'),
    ('source', 'salesforce'): ('salesforce', 'simple_salesforce'),
    ('destination', 'salesforce'): ('salesforce', 'singer_sdk'),
    ('source', 'snowflake'): ('snowflake', 'snowflake.connector'),
    ('destination', 'snowflake'): ('snowflake', 'snowflake.connector'),
    ('source', 'stripe'): ('stripe', 'stripe'),
    ('source', 'teradata'): ('teradata', 'teradatasql'),
    ('destination', 'teradata'): ('teradata', 'teradatasql'),
    ('source', 'twitter_ads'): ('twitter-ads', 'twitter_ads'),
    ('source', 'zendesk'): ('zendesk', 'zenpy'),
}


# Engine connectors written for the engine, with no Python program to fall back to.
ENGINE_NATIVE = {('source', 'clickhouse')}

# The Python fallback of each engine connector: a module of its libraries to look for.
FALLBACK_MODULES: Dict[Tuple[str, str], str] = {
    ('source', 'amazon_s3'): 'boto3',
    ('source', 'api'): 'magic',
    ('source', 'azure_blob_storage'): 'azure.storage.blob',
    ('source', 'dynamodb'): 'boto3',
    ('source', 'google_cloud_storage'): 'google.cloud.storage',
    ('source', 'mongodb'): 'pymongo',
    ('source', 'mssql'): 'pyodbc',
    ('source', 'mysql'): 'mysql.connector',
    ('source', 'postgresql'): 'psycopg2',
    ('source', 'sftp'): 'paramiko',
    ('destination', 'amazon_s3'): 'boto3',
    ('destination', 'amplitude'): 'requests',
    ('destination', 'clickhouse'): 'clickhouse_sqlalchemy',
    ('destination', 'delta_lake_azure'): 'deltalake',
    ('destination', 'delta_lake_s3'): 'deltalake',
    ('destination', 'elasticsearch'): 'elasticsearch',
    ('destination', 'google_cloud_storage'): 'google.cloud.storage',
    ('destination', 'kafka'): 'kafka',
    ('destination', 'mongodb'): 'pymongo',
    ('destination', 'mssql'): 'pyodbc',
    ('destination', 'mysql'): 'mysql.connector',
    ('destination', 'opensearch'): 'opensearchpy',
    ('destination', 'postgresql'): 'psycopg2',
    ('destination', 'trino'): 'trino',
}


def requested_runtime(config: Optional[Dict] = None) -> str:
    """`engine` or `python`: the connector config's `singer_runtime`, else
    MAGE_SINGER_RUNTIME, else the engine."""
    value = (config or {}).get(RUNTIME_KEY) or os.getenv(RUNTIME_ENV) or ENGINE
    value = str(value).strip().lower()
    if value not in (ENGINE, PYTHON):
        raise SingerRuntimeError(
            f'singer_runtime (or {RUNTIME_ENV}) is {value!r}: it takes engine or python.'
        )
    return value


def fallback_hint(role: str, uuid: str) -> str:
    """What to do when the engine fails a connector that has a Python fallback."""
    if not engine_only(role, uuid):
        return ''
    note = ''
    if uuid == 'mssql':
        note = (' The SQL Server Python program also needs Microsoft\'s ODBC driver 18, '
                'which MageML does not install.')
    return (
        f'If the engine is at fault, the {uuid} {role}\'s Python program can run instead: '
        f'uv pip install "mage-ml[{FALLBACK_EXTRA}]", then set {RUNTIME_KEY}: python in the '
        f'{role}\'s config (or {RUNTIME_ENV}=python for every connector).{note} Please '
        'report the engine\'s error too.'
    )


def explain_failure(message: str, command: List[str], role: str, uuid: str) -> str:
    """An engine run's error with the fallback's hint; other runs' as they are."""
    if not is_engine(command):
        return message
    hint = fallback_hint(role, uuid)
    return f'{message}\n\n{hint}' if hint and hint not in message else message


class EngineRunFailed(subprocess.CalledProcessError):
    """An engine run that exited with an error: the process error, with the fallback's hint
    in its text. A CalledProcessError still, for callers that look for one."""

    def __init__(self, returncode: int, cmd, hint: str):
        super().__init__(returncode, cmd)
        self.hint = hint

    def __str__(self) -> str:
        return f'{super().__str__()}\n\n{self.hint}'


def run_failed(returncode: int, cmd_text, args: List[str], role: str,
               uuid: str) -> subprocess.CalledProcessError:
    """The error to raise for a Singer run that exited with `returncode`: with the
    fallback's hint when the engine ran it."""
    hint = fallback_hint(role, uuid) if is_engine(args) else ''
    if hint:
        return EngineRunFailed(returncode, cmd_text, hint)
    return subprocess.CalledProcessError(returncode, cmd_text)


def _python_fallback(role: str, uuid: str, module_file_path: str) -> List[str]:
    """The Python program of an engine connector, or why it cannot run."""
    if (role, uuid) in ENGINE_NATIVE:
        raise SingerRuntimeError(
            f'The {uuid} {role} runs on the engine only: it has no Python program. Remove '
            f'{RUNTIME_KEY}: python from its config (and {RUNTIME_ENV}=python from the '
            'environment).'
        )
    module = FALLBACK_MODULES.get((role, uuid))
    if not os.path.exists(module_file_path) or (module and not _installed(module)):
        raise SingerRuntimeError(
            f'The {uuid} {role} is set to run on its Python program ({RUNTIME_KEY}: python), '
            f'whose libraries are not installed: uv pip install "mage-ml[{FALLBACK_EXTRA}]".'
        )
    return [PYTHON_COMMAND, module_file_path]


def _installed(module: str) -> bool:
    try:
        return importlib.util.find_spec(module) is not None
    except (ImportError, ValueError):
        return False


def missing_extra(role: str, uuid: str) -> Optional[str]:
    """The extra to install for a Python connector whose libraries are not installed."""
    needs = CONNECTOR_EXTRAS.get((role, uuid))
    if needs is None or _installed(needs[1]):
        return None
    return needs[0]


def engine_only(role: str, uuid: str) -> bool:
    return uuid in ENGINE_ONLY.get(role, ())


def is_engine(command: List[str]) -> bool:
    return len(command) >= 2 and command[1] == 'singer'


def program(role: str, uuid: str, module_file_path: str,
            standard_module_file_path: Optional[str] = None,
            config: Optional[Dict] = None) -> List[str]:
    """
    The command's head for a Singer program: [engine, 'singer', role, uuid] for a connector
    the engine runs, unless its config or MAGE_SINGER_RUNTIME asks for the Python fallback;
    [python, module_file_path] for the others. A module other than MageML's own (a project's
    custom connector) always runs as it is.
    """
    custom = (standard_module_file_path is not None and module_file_path
              and os.path.abspath(module_file_path) != os.path.abspath(standard_module_file_path))
    if engine_only(role, uuid) and not custom:
        if requested_runtime(config) == PYTHON:
            return _python_fallback(role, uuid, module_file_path)
        return _engine_program(role, uuid)
    extra = None if custom else missing_extra(role, uuid)
    if extra:
        raise SingerRuntimeError(
            f'The {uuid} {role} needs its libraries: uv pip install '
            f'"mage-integrations[{extra}]" (or "mage-ml[integrations-all]" for every '
            'connector).'
        )
    return [PYTHON_COMMAND, module_file_path]


def _engine_program(role: str, uuid: str) -> List[str]:
    """The engine's program for a connector, or why it cannot run."""
    binary = _engine()
    if binary is None:
        raise SingerRuntimeError(
            f'The {uuid} {role} runs on the engine, which is not installed: '
            'uv pip install "mage-ml[integrations]" (Linux x86_64 and aarch64, macOS on Apple '
            'silicon), or set MAGE_ENGINE_PATH to a mage-service binary. Elsewhere its Python '
            f'program runs it: uv pip install "mage-ml[{FALLBACK_EXTRA}]" and set '
            f'{RUNTIME_KEY}: python in its config (or {RUNTIME_ENV}=python).'
        )
    if uuid not in engine_connectors(binary, role):
        available = ', '.join(engine_connectors(binary, role)) or 'none'
        raise SingerRuntimeError(
            f'The {uuid} {role} runs on the engine, and the engine at {binary} does not '
            f'have it (it has: {available}); update it: uv pip install -U mageml-engine.'
        )
    return [binary, 'singer', role, uuid]


def command(role: str, uuid: str, module_file_path: str, arguments: List[str],
            config: Optional[Dict] = None) -> List[str]:
    """The whole command for a Singer program run with `arguments` (a sync, discovery, a
    connection test, a count, a sample, a truncation)."""
    return [*program(role, uuid, module_file_path, config=config), *arguments]

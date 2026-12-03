"""
Which program runs a Singer source or destination (ADR-0050). A connector the engine has runs
on the engine only: its Python program was removed once the engine's matched it (Rust only, no
overlap). Every other connector runs on its Python program. Both take the same flags and read
and write the same files, so the caller only swaps the command's head.
"""
import functools
import importlib.util
import os
import subprocess
from typing import Dict, List, Optional, Tuple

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


# The extra of mage-integrations that installs a Python connector's libraries, and a module
# of them to look for. A connector not named needs only mage-integrations itself.
CONNECTOR_EXTRAS: Dict[Tuple[str, str], Tuple[str, str]] = {
    ('source', 'airtable'): ('airtable', 'pyairtable'),
    ('destination', 'airtable'): ('airtable', 'pyairtable'),
    ('source', 'amazon_s3'): ('amazon-s3', 'boto3'),
    ('source', 'api'): ('api', 'magic'),
    ('source', 'azure_blob_storage'): ('azure-blob-storage', 'azure.storage.blob'),
    ('source', 'bigquery'): ('bigquery', 'google.cloud.bigquery'),
    ('destination', 'bigquery'): ('bigquery', 'google.cloud.bigquery'),
    ('source', 'couchbase'): ('couchbase', 'couchbase'),
    ('source', 'doris'): ('doris', 'mysql.connector'),
    ('destination', 'doris'): ('doris', 'mysql.connector'),
    ('source', 'dynamodb'): ('dynamodb', 'boto3'),
    ('destination', 'elasticsearch'): ('elasticsearch', 'elasticsearch'),
    ('source', 'facebook_ads'): ('facebook-ads', 'facebook_business'),
    ('source', 'google_ads'): ('google-ads', 'google.ads.googleads'),
    ('source', 'google_analytics'): ('google-analytics', 'google.analytics.data_v1beta'),
    ('source', 'google_cloud_storage'): ('google-cloud-storage', 'google.cloud.storage'),
    ('source', 'google_search_console'): ('google-search-console', 'googleapiclient'),
    ('source', 'google_sheets'): ('google-sheets', 'googleapiclient'),
    ('source', 'hubspot'): ('hubspot', 'attr'),
    ('source', 'mongodb'): ('mongodb', 'pymongo'),
    ('destination', 'mongodb'): ('mongodb', 'singer_sdk'),
    ('destination', 'opensearch'): ('opensearch', 'opensearchpy'),
    ('source', 'oracledb'): ('oracledb', 'oracledb'),
    ('destination', 'oracledb'): ('oracledb', 'oracledb'),
    ('source', 'pipedrive'): ('pipedrive', 'pendulum'),
    ('source', 'postmark'): ('postmark', 'httpx'),
    ('source', 'redshift'): ('redshift', 'redshift_connector'),
    ('destination', 'redshift'): ('redshift', 'redshift_connector'),
    ('source', 'salesforce'): ('salesforce', 'simple_salesforce'),
    ('destination', 'salesforce'): ('salesforce', 'singer_sdk'),
    ('source', 'sftp'): ('sftp', 'paramiko'),
    ('source', 'snowflake'): ('snowflake', 'snowflake.connector'),
    ('destination', 'snowflake'): ('snowflake', 'snowflake.connector'),
    ('source', 'stripe'): ('stripe', 'stripe'),
    ('source', 'teradata'): ('teradata', 'teradatasql'),
    ('destination', 'teradata'): ('teradata', 'teradatasql'),
    ('destination', 'trino'): ('trino', 'trino'),
    ('source', 'twitter_ads'): ('twitter-ads', 'twitter_ads'),
    ('source', 'zendesk'): ('zendesk', 'zenpy'),
}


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

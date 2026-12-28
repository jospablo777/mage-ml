"""
Batch blocks as the service runs them: SQL, Python, R and Rust blocks, conditions, monitors
and contracts.
"""
import os
import re
from pathlib import Path
from typing import Dict, List, Optional

from .base import (
    IMAGE_R_VERSION,
    NOTEBOOK_TYPES,
    SUPPORTED_TYPES,
    Capture,
    ExportError,
    _bundle_name,
    _digest,
    _json_safe,
    _r_version_of,
)
from .connectors import compile_stream_config
from .settings import _rust_io_config

SQL_PROVIDERS = (
    'postgres', 'mysql', 'duckdb', 'clickhouse', 'trino', 'bigquery', 'snowflake', 'redshift',
    'db2', 'druid', 'sqlserver',
)


# The client each database's SQL blocks run with, and the extra that installs it. The image
# installs what this environment has: an export without the client made an image whose SQL
# blocks failed on their first run.
SQL_CLIENTS = {
    'postgres': ('psycopg2', 'postgres'),
    'mysql': ('mysql.connector', 'mysql'),
    'duckdb': ('duckdb', 'duckdb'),
    'clickhouse': ('clickhouse_connect', 'clickhouse'),
    'trino': ('trino', 'trino'),
    'bigquery': ('google.cloud.bigquery', 'bigquery'),
    'snowflake': ('snowflake.connector', 'snowflake'),
    'redshift': ('redshift_connector', 'redshift'),
    'db2': ('ibm_db', 'db2'),
    'druid': ('pydruid', 'druid'),
    # pymssql's wheels carry FreeTDS, so the image needs no ODBC driver.
    'sqlserver': ('pymssql', 'mssql'),
}


def _client_missing(module: str) -> bool:
    import importlib.util

    try:
        return importlib.util.find_spec(module) is None
    except (ImportError, ValueError):
        return True


def _sql_unsupported(block) -> Optional[str]:
    configuration = block.configuration or {}
    provider = configuration.get('data_provider')
    if provider in SQL_CLIENTS and _client_missing(SQL_CLIENTS[provider][0]):
        module, extra = SQL_CLIENTS[provider]
        return (
            f'a SQL block on {provider}, whose client ({module}) is not installed here, so the '
            f'image would not have it: install it with uv pip install "mage-ml[{extra}]" and '
            'export again.'
        )
    if provider not in SQL_PROVIDERS:
        return (
            f'a SQL block on {provider or "no data provider"}; services run SQL blocks on '
            'PostgreSQL, MySQL, DuckDB, ClickHouse, Trino, BigQuery, Snowflake, Redshift, Db2, '
            'Druid and SQL Server.'
        )
    if provider == 'druid' and not configuration.get('use_raw_sql'):
        return ('a Druid SQL block that writes its table; Druid takes queries only, so its '
                'blocks run with raw SQL on.')
    if not configuration.get('data_provider_profile'):
        return 'a SQL block without a data provider profile (io_config.yaml).'
    if 'block_output' in (block.content or ''):
        return 'a SQL block that uses block_output(), which services do not support yet.'
    return None


def _sql_table_name(pipeline, block) -> str:
    """The table of a block's output in SQL, as Block.table_name in a pipeline run."""
    from mage_ai.shared.utils import clean_name

    configured = (block.configuration or {}).get('data_provider_table')
    if configured:
        return configured
    return f'{pipeline.uuid}_{clean_name(block.uuid)}_{pipeline.version_name}'


def _sql_details(pipeline, block) -> Dict:
    """What the service's SQL runner needs from the block and its upstream blocks."""
    upstream = []
    for parent in block.upstream_blocks:
        language = str(getattr(parent.language, 'value', parent.language))
        configuration = _json_safe(parent.configuration or {})
        entry = dict(
            uuid=parent.uuid,
            type=str(getattr(parent.type, 'value', parent.type)),
            language=language,
            configuration=configuration,
            table_name=_sql_table_name(pipeline, parent),
        )
        if language == 'sql' and configuration.get('use_raw_sql'):
            # A raw SELECT on the same database is inlined into the query.
            entry['content'] = parent.content or ''
        upstream.append(entry)
    return dict(table_name=_sql_table_name(pipeline, block), upstream=upstream)


def _r_project(project: Path) -> Path:
    """
    The project's rv environment, which the image installs as rv.lock pins it. Found as
    Mage finds it (MAGE_R_PROJECT_DIR, <project>/r, the project); R need not be installed.
    """
    configured = os.getenv('MAGE_R_PROJECT_DIR')
    if configured:
        path = Path(configured)
        candidates = [path if path.is_absolute() else project / path]
    else:
        candidates = [project / 'r', project]
    directory = next((c for c in candidates if (c / 'rproject.toml').is_file()), None)
    if directory is None:
        raise ExportError([
            'R blocks need an R environment managed by rv, so the image installs the same '
            f'packages: run `mage r init {project}`.'
        ])
    if not (directory / 'rv.lock').is_file():
        raise ExportError([
            f'{directory} has no rv.lock; run `mage r sync {project}` so the image installs '
            'the versions the blocks ran with.'
        ])
    r_system_packages(directory)
    return directory.resolve()


R_SYSTEM_PACKAGES = 'system-packages.txt'
DEBIAN_PACKAGE = re.compile(r'^[a-z0-9][a-z0-9+.\-]+$')


def r_system_packages(directory: Path) -> List[str]:
    """
    The Debian packages that the R packages of the rv project need to build, beyond those
    the image installs, from system-packages.txt next to rproject.toml: one name per line,
    with # comments. For example libgdal-dev for sf.
    """
    path = directory / R_SYSTEM_PACKAGES
    if not path.is_file():
        return []
    names = []
    invalid = []
    for line in path.read_text(encoding='utf-8').splitlines():
        for name in line.split('#', 1)[0].split():
            (names if DEBIAN_PACKAGE.match(name) else invalid).append(name)
    if invalid:
        raise ExportError([
            f'{path} lists names that are not Debian package names: {", ".join(invalid)}.'
        ])
    return list(dict.fromkeys(names))


TIME_FORMATS = ('epoch_ms', 'epoch_s', 'rfc3339')


def _event_time(source_block, pipeline, prefix: str, has_dead_letter: bool,
                problems: List[str]) -> Optional[Dict]:
    """
    The stream's event time, from the source block's `event_time`:

        event_time:
          field: created_at     # without it, the source's timestamp
          format: rfc3339       # epoch_ms (default), epoch_s or rfc3339
          lateness_seconds: 30  # how late an event may arrive and be on time
          on_late: dead_letter  # or pass: keep late messages and count them
          idle_seconds: 60      # a partition quiet this long moves its event time on
                                # with the clock
    """
    try:
        config = compile_stream_config(Path(source_block.file_path).read_text(encoding='utf-8'),
                                       getattr(pipeline, 'variables', None))
    except (OSError, ValueError):
        return None
    value = config.get('event_time')
    if value is None:
        return None
    where = f'{prefix}, source {source_block.uuid}: event_time'
    if not isinstance(value, dict):
        problems.append(f'{where} is a mapping, such as {{field: created_at, '
                        'lateness_seconds: 30}.')
        return None
    time = dict(format=value.get('format') or 'epoch_ms',
                on_late=value.get('on_late') or 'dead_letter')
    if value.get('field'):
        time['field'] = str(value['field'])
    if time['format'] not in TIME_FORMATS:
        problems.append(f'{where}: format is one of {", ".join(TIME_FORMATS)}.')
    if time['on_late'] not in ('dead_letter', 'pass'):
        problems.append(f'{where}: on_late is dead_letter or pass.')
    lateness = value.get('lateness_seconds', 0)
    if isinstance(lateness, bool) or not isinstance(lateness, (int, float)) or lateness < 0:
        problems.append(f'{where}: lateness_seconds is a number of seconds, 0 or more.')
    else:
        time['lateness_ms'] = int(lateness * 1000)
    idle = value.get('idle_seconds')
    if idle is not None:
        if isinstance(idle, bool) or not isinstance(idle, (int, float)) or idle <= 0:
            problems.append(f'{where}: idle_seconds is a number of seconds, more than 0.')
        else:
            time['idle_ms'] = int(idle * 1000)
    if time['on_late'] == 'dead_letter' and not has_dead_letter:
        problems.append(
            f'{where}: late messages go to the dead-letter sink, and the stream has none. Add '
            'a sink with dead_letter: true, or set on_late: pass to keep them and count them.')
    return time


def _apply_object_buffers(prefix: str, source: Dict, sinks: List[Dict], batch: Dict,
                          capture_: Capture) -> None:
    """Object storage sinks' buffers set larger batches: one object holds one batch."""
    buffers = [(s.pop('buffer_bytes', None), s.pop('buffer_ms', None)) for s in sinks]
    sizes = [b for b, _ in buffers if b]
    waits = [w for _, w in buffers if w]
    if not sizes and not waits:
        return
    if source.get('kind') == 'http':
        capture_.notes.append(
            f'{prefix}: object storage buffer settings are not applied to a webhook stream, '
            'whose callers wait for the sinks; each request\'s messages make one object.'
        )
        return
    if sizes:
        batch['max_bytes'] = max(sizes)
        # Size decides, as in Mage's buffer: a count that is reached first does not.
        batch['max_records'] = max(batch['max_records'], 1_000_000)
    if waits:
        batch['max_wait_ms'] = max(batch['max_wait_ms'], max(waits))
    capture_.notes.append(
        f'{prefix}: batches hold up to {batch.get("max_bytes", 8 * 1024 * 1024) // 1024} KiB '
        f'or {batch["max_wait_ms"] // 1000} s of messages, from the object storage buffer '
        'settings; each batch becomes one object, written before its messages are '
        'acknowledged.'
    )


def _block_entry(pipeline, block, project: Path, repo_config, capture_: Capture,
                 problems: List[str], conditionals: Dict[str, Dict],
                 stream: bool = False) -> Optional[Dict]:
    """
    A block for the manifest, or None when it is left out (with a note or a problem).
    `stream`: a stream's transformer.
    """
    from mage_ai.data_preparation.models.block.dynamic.utils import (
        is_dynamic_block,
        is_dynamic_block_child,
        is_replicated_block,
    )
    from mage_ai.data_preparation.shared.retry import RetryConfig, resolve_retry_config

    prefix = f'Pipeline {pipeline.uuid}'
    block_type = str(getattr(block.type, 'value', block.type))
    language = str(getattr(block.language, 'value', block.language))
    where = f'{prefix}, block {block.uuid}'
    if block_type in NOTEBOOK_TYPES:
        capture_.notes.append(
            f'{where}: a {block_type} block; it is notebook only and left out.',
        )
        return None
    if block_type not in SUPPORTED_TYPES:
        problems.append(f'{where} is a {block_type} block, which services do not run yet.')
        return None
    if language not in ('python', 'rust', 'r', 'sql'):
        problems.append(
            f'{where} is written in {language}; services run Python, R, Rust and SQL '
            'blocks.',
        )
        return None
    if language == 'sql':
        reason = _sql_unsupported(block)
        if reason:
            problems.append(f'{where}: {reason}')
            return None
    if is_dynamic_block(block) or is_dynamic_block_child(block) or is_replicated_block(block):
        problems.append(f'{where} is dynamic or replicated, which services do not run yet.')
        return None
    if getattr(block, 'callback_blocks', None):
        problems.append(f'{where} has callbacks, which services do not run yet.')
        return None
    conditions = []
    for conditional in getattr(block, 'conditional_blocks', None) or []:
        entry_ = _conditional_entry(conditional, project, prefix, problems)
        if entry_ is not None:
            conditions.append(conditional.uuid)
            conditionals.setdefault(conditional.uuid, entry_)
            capture_.files.add(Path(conditional.file_path).resolve())
    if (block.configuration or {}).get('variables'):
        problems.append(
            f'{where} reads its upstream with chunk or batch settings, which services do not '
            'support yet.'
        )
        return None
    environment = _block_environment(block, language, project, where, problems, capture_)
    if environment is False:
        return None
    monitors = _monitor_checks(pipeline, block, project, where, problems, capture_.notes)
    contract = _contract_check(block, project, where, problems, capture_.notes)
    path = Path(block.file_path).resolve()
    if not path.is_file():
        problems.append(f'{where}: its file {path} is missing.')
        return None
    retry = RetryConfig.load(config=resolve_retry_config(
        getattr(repo_config, 'retry_config', None),
        getattr(pipeline, 'retry_config', None),
        block.retry_config,
    ))
    entry = dict(
        uuid=block.uuid,
        type=block_type,
        language=language,
        file=str(path.relative_to(project)),
        sha256=_digest(path),
        upstream=list(block.upstream_block_uuids or []),
        retry=dict(
            retries=int(retry.retries or 0),
            delay_seconds=float(retry.delay or 0),
            # A delay above max_delay is kept, as in MageML (shared/retry.py, retry_wait).
            max_delay_seconds=float(max(retry.max_delay or 0, retry.delay or 0)),
            exponential_backoff=bool(retry.exponential_backoff),
        ),
        configuration=_json_safe(block.configuration or {}),
    )
    if retry.never_retry:
        # Only when set: an engine older than 0.2.14 refuses a key it does not know.
        entry['retry']['never_retry'] = retry.never_retry
    if language in ('r', 'rust'):
        # The block's choice or its pipeline's, resolved: the engine reads only the block.
        key = f'{language}_environment'
        entry['configuration'].pop(key, None)
        if environment:
            entry['configuration'][key] = environment
    if conditions:
        entry['conditions'] = conditions
    if contract is not None:
        entry['contract'] = contract
        capture_.has_checks = True
    if monitors:
        entry['monitors'] = monitors
        capture_.has_checks = True
    timeout = getattr(block, 'timeout', None)
    if timeout:
        entry['timeout_seconds'] = int(timeout)
    if language == 'sql':
        entry['sql'] = _sql_details(pipeline, block)
    if language == 'rust':
        crate = _prepare_rust_block(block, project, problems, where, stream=stream,
                                    environment=environment)
        if crate:
            entry['binary'] = f'bin/{_bundle_name(environment)}'
            entry['entry'] = crate
            capture_.rust_blocks.append((block.uuid, crate))
            if environment:
                capture_.rust_environments[crate] = environment
            if stream:
                capture_.rust_stream_crates.add(crate)
        profile = _rust_io_config(block, path, project, problems, where)
        if profile is not None:
            entry['io_config'] = profile
    capture_.files.add(path)
    return entry


def _conditional_entry(conditional, project: Path, prefix: str,
                       problems: List[str]) -> Optional[Dict]:
    """A conditional block for the manifest; services run Python conditionals."""
    where = f'{prefix}, conditional block {conditional.uuid}'
    language = str(getattr(conditional.language, 'value', conditional.language))
    if language != 'python':
        problems.append(
            f'{where} is written in {language}; services run conditional blocks written in '
            'Python. Rewrite it in Python, or remove it from the blocks it guards.'
        )
        return None
    path = Path(conditional.file_path).resolve()
    if not path.is_file():
        problems.append(f'{where}: its file {path} is missing.')
        return None
    return dict(uuid=conditional.uuid, file=str(path.relative_to(project)), sha256=_digest(path))


def _monitor_checks(pipeline, block, project: Path, where: str, problems: List[str],
                    notes: List[str]) -> List[Dict]:
    """
    The monitors that watch the block, for the service to run after it as MageML runs
    them: each one's settings, and for a run:<id> baseline MageML's record of that run.
    """
    from dataclasses import asdict

    from mage_ai.orchestration import monitors

    for broken in monitors.broken_monitors_for(str(project), pipeline.uuid, block.uuid):
        problems.append(f'{where}: monitor {broken["monitor"]}: {broken["error"]}')
    checks = []
    for monitor in monitors.monitors_for(str(project), pipeline.uuid, block.uuid):
        entry = dict(
            name=monitor.name,
            output=int(monitor.output.split('_')[1]),
            settings=_json_safe(asdict(monitor)),
        )
        if monitor.baseline != 'previous':
            run_id = int(monitor.baseline.split(':', 1)[1])
            record = next(
                (r for r in monitors.saved(pipeline, monitor) if r['pipeline_run_id'] == run_id),
                None,
            )
            if record is None:
                problems.append(
                    f'{where}: monitor {monitor.name} compares with run {run_id}, which has no '
                    'monitor record in this project; run it, or use baseline: previous.'
                )
                continue
            entry['baseline'] = _json_safe(record)
        engines = [name for name in ('evidently', 'nannyml') if getattr(monitor, name)]
        if monitor.on_fail:
            engines.append(f'on_fail (starting {monitor.on_fail["run_pipeline"]})')
        notes.append(
            f'{where}: the service runs monitor {monitor.name} after the block; its results are '
            'in the run log and /metrics'
            + (f'; {" and ".join(engines)} run in MageML only.' if engines else '.')
        )
        checks.append(entry)
    return checks


def _contract_check(block, project: Path, where: str, problems: List[str],
                    notes: List[str]) -> Optional[Dict]:
    """
    The block's data contract for the service to check after the block, as MageML runs
    check it: the contract document, the output and the enforcement. None without one.
    """
    from mage_ai.data_preparation import contracts

    try:
        binding = contracts.binding_of(block)
        if binding is None or binding.enforcement == 'off':
            return None
        document = contracts.load_contract(binding.name, str(project))
    except contracts.ContractError as error:
        problems.append(f'{where}: {error}')
        return None
    if binding.version and not contracts._version_matches(document.get('version'),
                                                          binding.version):
        problems.append(
            f'{where} expects version {binding.version} of contract {binding.name}, which is '
            f'at version {document.get("version") or "(none)"}.'
        )
        return None
    notes.append(
        f'{where}: the service checks its output against contract {binding.name} '
        f'({binding.enforcement}).'
    )
    return dict(
        name=binding.name,
        enforcement=binding.enforcement,
        output=int(binding.output.split('_')[1]),
        document=document,
    )


def _block_environment(block, language: str, project: Path, where: str,
                       problems: List[str], capture_: 'Capture'):
    """
    The named R or Rust environment an R or Rust block runs in (ADR-0040): None for the
    default (and other languages), False when the block cannot be exported. A named R
    environment must be on the image's R version, with an rv.lock.
    """
    from mage_ai.data_preparation import block_environments

    if language not in ('r', 'rust'):
        return None
    try:
        name = block_environments.require(
            str(project), language, block_environments.selection(block, language),
        )
    except block_environments.EnvironmentNameError as error:
        problems.append(f'{where}: {error}')
        return False
    if name == block_environments.DEFAULT:
        return None
    if language == 'r' and name not in capture_.r_environments:
        folder = block_environments.folder(str(project), 'r', name)
        if not (folder / 'rv.lock').is_file():
            problems.append(
                f'{where} runs in R environment {name}, which has no rv.lock; run `mage r sync '
                f'{project} --environment {name}` so the image installs the versions the '
                'blocks ran with.'
            )
            return False
        version = _r_version_of(folder)
        if version and not IMAGE_R_VERSION.startswith(version) and \
                not version.startswith(IMAGE_R_VERSION):
            problems.append(
                f'{where} runs in R environment {name}, which asks for R {version}; service '
                f'images have R {IMAGE_R_VERSION}. Set r_version = "{IMAGE_R_VERSION}" in its '
                'rproject.toml, or keep the pipeline in MageML.'
            )
            return False
        r_system_packages(folder)
        capture_.r_environments[name] = folder.resolve()
    return name


def _prepare_rust_block(block, project: Path, problems: List[str], where: str,
                        stream: bool = False, environment: Optional[str] = None
                        ) -> Optional[str]:
    from mage_ai.data_preparation.models.block.rust import build as rust_build

    try:
        prepared = rust_build.prepare(
            Path(block.file_path).read_text(encoding='utf-8'), block.type, block.uuid, str(project),
            stream=stream, environment=environment,
        )
    except Exception as error:
        problems.append(f'{where}: {error}')
        return None
    return prepared.crate

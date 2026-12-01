"""
`mage export service`: pipelines of a Mage project as a standalone Docker service.

The export reads the project and writes a build context:

    <out>/
      service.json         what the service runs (see pipeline_services/service/crates/core)
      <project>/           the block files, shared code, io_config.yaml
      python/mage_ai/      the part of Mage that blocks import, and the block worker
      rust/                the Rust blocks' crates, built in the image
      build/mage_service/  the service's source, built in the image
      pyproject.toml       the Python packages the blocks need, pinned to the versions
                           that ran them, and the project's requirements.txt folded in
      uv.lock              every package and its hashes, for Linux on amd64 and arm64;
                           the image installs exactly these (uv sync --locked)
      requirements.txt     the same packages, exported from uv.lock for scanners
      manifest.json        what the export holds: versions, locks, models, file digests
      Dockerfile, compose.yaml, .dockerignore, README.md, report.txt

It only reads the project: it never syncs triggers or writes the metadata database. A
block or setting the service does not support stops the export with a reason; nothing is
dropped silently.
"""
import ast
import csv
import hashlib
import importlib.metadata
import json
import os
import re
import shutil
import string
import subprocess
import sys
import textwrap
import threading
from collections import Counter
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Set, Tuple

import yaml

from mage_ai.pipeline_services.secrets import (
    CLOUD_SECRET_FUNCTIONS,
    cloud_secret_source,
    cloud_secret_variable_name,
    secret_variable_name,
)

SCHEMA_VERSION = 2
MAGE_ROOT = Path(__file__).resolve().parents[1]
REPO_ROOT = MAGE_ROOT.parent
# The service's Rust workspace ships inside the package, as the Rust block SDK does.
SERVICE_SOURCE = Path(__file__).resolve().parent / 'service'
TEMPLATES = Path(__file__).resolve().parent / 'templates'
SUPPORTED_TYPES = ('data_loader', 'transformer', 'data_exporter', 'custom')
# Notebook-only blocks; they never run in a pipeline run.
NOTEBOOK_TYPES = ('chart', 'markdown', 'scratchpad')
# Packages every Python service needs: the worker exchanges tables as Arrow.
BASE_PACKAGES = ('pyarrow',)
# Distributions Mage brings that a service never needs.
EXCLUDED_DISTRIBUTIONS = {'mage-ml', 'mage-ai', 'mage-integrations', 'pip', 'setuptools'}
# Parts of mage_ai blocks never import.
MAGE_EXCLUDED_DIRS = {
    'frontend', 'tests', 'frontend_dist', 'frontend_dist_base_path_template', '__pycache__',
}
# Rust sources the image builds separately.
MAGE_EXCLUDED_PATHS = (
    Path('pipeline_services/service'),
    Path('data_preparation/models/block/rust/sdk'),
)
# Mage's R runner and its mageml R package: every file, whatever its suffix.
R_RUNNER = Path('data_preparation/models/block/r')
MAGE_DATA_SUFFIXES = ('.py', '.yaml', '.yml', '.json', '.jinja', '.sql', '.txt')
SKIPPED_PROJECT_DIRS = {
    '.variables', '.logs', '.file_versions', '__pycache__', '.mage_temp_profiles', 'pipelines',
    'rust', 'r', '.git', 'node_modules',
}


class ExportError(Exception):
    def __init__(self, problems: List[str]):
        super().__init__('\n'.join(problems))
        self.problems = problems


@dataclass
class Capture:
    name: str
    project: Path
    manifest: Dict
    files: Set[Path] = field(default_factory=set)
    rust_blocks: List[Tuple[str, str]] = field(default_factory=list)  # (block uuid, crate)
    # Crates of Rust stream transformers: resident programs (mage::serve_stream).
    rust_stream_crates: Set[str] = field(default_factory=set)
    requirements: Dict[str, str] = field(default_factory=dict)
    notes: List[str] = field(default_factory=list)
    unresolved_imports: Set[str] = field(default_factory=set)
    # (name, uri) of each ML model to embed.
    models: List[Tuple[str, str]] = field(default_factory=list)
    # Per model: {sample, challengers: [{name, uri}]}, scored in the shadow (item 79).
    challengers: Dict[str, Dict] = field(default_factory=dict)
    # Per model: its audit settings (item 80).
    audits: Dict[str, Dict] = field(default_factory=dict)
    # Whether the copied Cargo.lock matches the exported crates, so the image builds --locked.
    rust_locked: bool = False
    # The rv environment R blocks run with (rproject.toml and rv.lock).
    r_project: Optional[Path] = None
    # Named R and Rust environments the blocks use (ADR-0040), by language: {name: folder}.
    r_environments: Dict[str, Path] = field(default_factory=dict)
    # The Rust environment of each exported crate; crates absent are in the default one.
    rust_environments: Dict[str, str] = field(default_factory=dict)
    # The pipeline environment (metadata.yaml `environment`) the Python blocks run in.
    environment: Optional[Any] = None
    # Python workers besides that environment, by alias: each a virtual environment in the
    # image, for the blocks that select it (block_workers: (pipeline, block) -> alias).
    extra_workers: Dict[str, Any] = field(default_factory=dict)
    block_workers: Dict[Tuple[str, str], str] = field(default_factory=dict)
    # Extra workers whose packages resolve to the same versions, built as one environment:
    # name -> dict(members, python, resolved) (_merge_extra_workers).
    merged_workers: Dict[str, Dict] = field(default_factory=dict)
    # Modules that read the included model files (.cbm: catboost), for the requirements.
    artifact_modules: Set[str] = field(default_factory=set)
    # Stream source and sink YAML files: their settings are in the manifest and only the
    # engine reads them, so they count in the source digest but are not copied.
    stream_files: Set[Path] = field(default_factory=set)
    # The uv that locked the Python packages; the image installs them with the same.
    uv_version: Optional[str] = None
    # A block has a data contract or a monitor: the engine builds with its checks.
    has_checks: bool = False
    # A stream has a SQL block, which the engine runs on Polars SQL (its sql feature).
    has_stream_sql: bool = False

    @property
    def streams(self) -> List[Dict]:
        return [p['stream'] for p in self.manifest['pipelines'] if p.get('stream')]

    @property
    def connector_kinds(self) -> Set[str]:
        kinds = set()
        for stream in self.streams:
            dead_letter = (stream.get('errors') or {}).get('dead_letter')
            for connector in [stream['source'], *stream['sinks'], *filter(None, [dead_letter])]:
                kinds.add(connector['kind'])
        return kinds

    @property
    def needs_kafka(self) -> bool:
        return 'kafka' in self.connector_kinds

    @property
    def engine_features(self) -> List[str]:
        """The engine's optional connectors the streams use, and its contract checker."""
        features = {ENGINE_FEATURES[k] for k in self.connector_kinds if k in ENGINE_FEATURES}
        if self.has_checks:
            features.add('checks')
        if self.has_stream_sql:
            features.add('sql')
        # Audit records can be copied off the instance (MAGE_SERVICE_AUDIT_URL).
        if self.audits:
            features.add('object-store')
        return sorted(features)

    @property
    def needs_ibm_mq(self) -> bool:
        return 'ibm_mq' in self.connector_kinds

    @property
    def needs_db2_client(self) -> bool:
        return any(name.lower().replace('_', '-') == 'ibm-db' for name in self.requirements) or any(
            b['language'] == 'sql' and (b.get('configuration') or {}).get('data_provider') == 'db2'
            for b in _batch_blocks(self.manifest)
        )

    @property
    def amd64_only(self) -> List[str]:
        """What IBM publishes for linux/amd64 only, which the image installs."""
        reasons = []
        if self.needs_ibm_mq:
            reasons.append("IBM MQ's client")
        if self.needs_db2_client:
            reasons.append("IBM's Db2 client (ibm_db)")
        return reasons

    @property
    def platforms(self) -> List[str]:
        """The platforms the image builds for."""
        return ['linux/amd64'] if self.amd64_only else list(TARGET_PLATFORMS)

    @property
    def needs_r(self) -> bool:
        return any(
            b['language'] == 'r' for p in self.manifest['pipelines'] for b in p['blocks']
        )

    @property
    def needs_default_r(self) -> bool:
        """Whether an R block runs in the project's default R environment."""
        return any(
            b['language'] == 'r' and not (b.get('configuration') or {}).get('r_environment')
            for p in self.manifest['pipelines'] for b in p['blocks']
        )

    @property
    def needs_python(self) -> bool:
        # The Python worker runs R blocks too, with Mage's R runner, and SQL blocks; a
        # stream's SQL blocks run in the engine.
        return any(
            b['language'] in ('python', 'r')
            for p in self.manifest['pipelines'] for b in p['blocks']
        ) or any(b['language'] == 'sql' for b in _batch_blocks(self.manifest))


def _digest(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _service_name(name: Optional[str], pipelines: List[str]) -> str:
    raw = name or (pipelines[0] if len(pipelines) == 1 else 'pipelines')
    slug = re.sub(r'[^a-z0-9-]+', '-', raw.lower()).strip('-')
    return slug or 'pipelines'


def capture(
    project: str,
    pipeline_uuids: List[str],
    name: Optional[str] = None,
    max_concurrent_runs: Optional[int] = None,
    models: Optional[List[str]] = None,
    includes: Optional[List[str]] = None,
    challengers: Optional[Dict[str, Dict]] = None,
    audits: Optional[Dict[str, Dict]] = None,
    alerts: Optional[Dict] = None,
) -> Capture:
    """Reads the pipelines and everything they need; raises ExportError with every problem."""
    from mage_ai.settings.repo import set_repo_path

    project_path = Path(project).resolve()
    if not (project_path / 'metadata.yaml').exists() and not (project_path / 'pipelines').is_dir():
        raise ExportError([
            f'{project_path} is not a Mage project: it has no metadata.yaml or pipelines folder.'
        ])
    set_repo_path(str(project_path))
    if str(project_path.parent) not in sys.path:
        sys.path.append(str(project_path.parent))

    from mage_ai.data_preparation.models.pipeline import Pipeline
    from mage_ai.data_preparation.repo_manager import get_repo_config

    problems: List[str] = []
    notes: List[str] = []
    service = _service_name(name, pipeline_uuids)
    repo_config = get_repo_config(str(project_path))
    capture_ = Capture(name=service, project=project_path, manifest={}, notes=notes)
    pipelines = []
    environments = {}
    for uuid in dict.fromkeys(pipeline_uuids):
        try:
            pipeline = Pipeline.get(uuid, repo_path=str(project_path), check_if_exists=True)
        except Exception as error:
            problems.append(f'Pipeline {uuid}: {error}')
            continue
        if pipeline is None:
            problems.append(f'Pipeline {uuid} does not exist in {project_path}.')
            continue
        entry = _pipeline_entry(pipeline, project_path, repo_config, capture_, problems,
                                max_concurrent_runs)
        if entry:
            pipelines.append(entry)
        environments[uuid] = _pipeline_environment(pipeline, problems, capture_)
    _check_after_runs(pipelines, notes, problems)
    for entry in pipelines:
        _check_integers(entry, problems)
    if problems:
        raise ExportError(problems)
    capture_.environment = _shared_environment(environments, problems)
    _check_extra_workers(capture_, problems)
    if problems:
        raise ExportError(problems)
    _merge_extra_workers(capture_)
    for entry in pipelines:
        for block in entry.get('blocks') or []:
            alias = capture_.block_workers.get((entry['uuid'], block['uuid']))
            if alias:
                block['python_worker'] = alias

    _include_shared_code(capture_, problems)
    _include_artifacts(capture_, includes or [], problems)
    for extra in ('io_config.yaml', 'requirements.txt', '__init__.py'):
        if (project_path / extra).is_file():
            capture_.files.add(project_path / extra)
    if problems:
        raise ExportError(problems)

    digest = hashlib.sha256()
    for path in sorted(capture_.files | capture_.stream_files):
        digest.update(str(path.relative_to(project_path)).encode())
        digest.update(_digest(path).encode())
    capture_.manifest = dict(
        schema_version=SCHEMA_VERSION,
        service=dict(
            name=service,
            project=project_path.name,
            exported_at=export_time(),
            mage_version=_mage_version(),
            source_sha256=digest.hexdigest(),
        ),
        pipelines=pipelines,
    )
    capture_.manifest['environment'] = _environment(capture_)
    if capture_.extra_workers or capture_.merged_workers:
        capture_.manifest['python_workers'] = {
            alias: f'workers/{alias}/.venv/bin/python'
            for alias in sorted([*capture_.extra_workers, *capture_.merged_workers])
        }
    if alerts:
        capture_.manifest['alerts'] = alerts
    if capture_.needs_default_r:
        capture_.r_project = _r_project(project_path)
    capture_.models = _models(capture_, models or [])
    capture_.challengers = dict(challengers or {})
    capture_.audits = dict(audits or {})
    missing = [m for m in capture_.challengers if m not in dict(capture_.models)]
    unaudited = [m for m in capture_.audits if m not in dict(capture_.models)]
    if missing or unaudited:
        raise ExportError(
            [f'Model {m} has challengers but the service embeds no model {m}.' for m in missing]
            + [f'Model {m} is audited but the service embeds no model {m}.' for m in unaudited]
        )
    if capture_.needs_python:
        capture_.requirements = _requirements(capture_)
        if capture_.environment is not None:
            _apply_environment(capture_)
    if capture_.amd64_only:
        notes.append(
            f'{" and ".join(capture_.amd64_only)}: IBM publishes it for linux/amd64 only, so '
            'the image builds for linux/amd64 only.'
        )
    return capture_


def _oversized(value, path: str):
    """(path, integer) for each integer that does not fit in 64 bits."""
    if isinstance(value, bool):
        return
    if isinstance(value, int) and not -2**63 <= value <= 2**64 - 1:
        yield path, value
    elif isinstance(value, dict):
        for key, item in value.items():
            yield from _oversized(item, f'{path}.{key}' if path else str(key))
    elif isinstance(value, list):
        for index, item in enumerate(value):
            yield from _oversized(item, f'{path}[{index}]')


def _check_integers(entry: Dict, problems: List[str]) -> None:
    """
    The service holds variables as JSON numbers of 64 bits: a larger integer would lose
    digits, so it stops the export with the variable's name.
    """
    sources = [('variable', entry.get('variables') or {})]
    sources += [
        (f"trigger {t.get('name')} variable", t.get('variables') or {})
        for t in entry.get('triggers') or []
    ]
    for what, variables in sources:
        for path, value in _oversized(variables, ''):
            problems.append(
                f"Pipeline {entry['uuid']}, {what} {path}: {value} is too large for a 64-bit "
                'integer and the service would lose digits; write it as a string.'
            )


def _check_after_runs(entries: List[Dict], notes: List[str], problems: List[str]) -> None:
    """
    After-run triggers in the service: one that follows a pipeline left out of the service
    could never start, so it is left out with a note; a loop stops the export.
    """
    from mage_ai.orchestration.after_runs import trigger_problems

    exported = {e['uuid'] for e in entries}
    pairs = []
    for entry in entries:
        kept = []
        for trigger in entry['triggers']:
            if trigger['kind'] == 'after_run' and trigger['after_pipeline'] not in exported:
                notes.append(
                    f"Pipeline {entry['uuid']}, trigger {trigger['name']}: it follows "
                    f"{trigger['after_pipeline']}, which is not in the service; left out."
                )
                continue
            kept.append(trigger)
            if trigger['kind'] == 'after_run' and trigger['active']:
                pairs.append((entry['uuid'], dict(
                    after_pipeline=trigger['after_pipeline'],
                    after_status=trigger['after_status'],
                )))
        entry['triggers'] = kept
    for index, (uuid, settings) in enumerate(pairs):
        others = pairs[:index] + pairs[index + 1:]
        found = trigger_problems(uuid, settings, others)
        if found:
            problems.append(f'Pipeline {uuid}: {found[0]}')
            break


def _pipeline_environment(pipeline, problems: List[str], capture_: Capture = None):
    """
    The Python environment the pipeline's Python blocks run in: its Python worker when
    they all select the same one, or its requirements environment; None for Mage's. When
    its blocks select several workers, the blocks without one (or, when all have one, the
    worker most of them select) run in that environment, and each other worker becomes a
    virtual environment of its own in the image (capture_.extra_workers).
    """
    from mage_ai.data_preparation import environments

    try:
        selections = {}
        for block in pipeline.blocks_by_uuid.values():
            if str(getattr(block.language, 'value', block.language)) != 'python':
                continue
            if str(getattr(block.type, 'value', block.type)) not in \
                    environments.SUPPORTED_BLOCK_TYPES:
                continue
            selections[block.uuid] = environments.worker_selection(block)
        workers = {s for s in selections.values() if s not in (None, 'mage')}
        if not workers:
            return environments.pipeline_environment(pipeline)
        named, broken = environments._scan_workers(pipeline.repo_path)
        missing = sorted(alias for alias in workers if alias not in named)
        for alias in missing:
            problems.append(
                f'Pipeline {pipeline.uuid} selects Python worker "{alias}", which cannot be '
                f'used: {broken[alias]["reason"]}' if alias in broken else
                f'Pipeline {pipeline.uuid} selects Python worker "{alias}", which does not '
                'exist.')
        if missing:
            return None
        if len(set(selections.values())) == 1:
            [alias] = workers
            return named[alias]
        if capture_ is None:
            return None
        defaults = [uuid for uuid, selected in selections.items() if selected in (None, 'mage')]
        if defaults:
            primary_alias, primary = None, environments.pipeline_environment(pipeline)
        else:
            counts = Counter(selections.values())
            primary_alias = sorted(counts, key=lambda alias: (-counts[alias], alias))[0]
            primary = named[primary_alias]
        for uuid, alias in selections.items():
            if alias in (None, 'mage', primary_alias):
                continue
            capture_.block_workers[(pipeline.uuid, uuid)] = alias
            capture_.extra_workers[alias] = named[alias]
        return primary
    except environments.PipelineEnvironmentError as error:
        problems.append(str(error))
        return None


def _merge_extra_workers(capture_: Capture) -> None:
    """
    Builds the extra workers whose packages resolve to the same versions as one environment
    (environments.combine_check, state same): the image holds those packages once, and the
    service runs their blocks in one process, so a chain no longer stops between them. The
    versions are the same, so the blocks run as they would apart. A worker with
    combine = false, or a check uv could not make, stays apart.
    MAGE_EXPORT_MERGE_WORKERS=0 keeps every worker apart.
    """
    from mage_ai.data_preparation import environments

    if len(capture_.extra_workers) < 2 or \
            (os.getenv('MAGE_EXPORT_MERGE_WORKERS') or '1').lower() in ('0', 'false', 'off'):
        return
    repo_path = str(capture_.project)
    groups: List[List[str]] = []
    answers: Dict[Tuple[str, ...], Dict] = {}
    for alias in sorted(capture_.extra_workers):
        for group in groups:
            try:
                answer = environments.combine_check(repo_path, group + [alias])
            except environments.PipelineEnvironmentError:
                continue
            if answer.get('state') == 'same' and answer.get('resolved'):
                group.append(alias)
                answers[tuple(group)] = answer
                break
        else:
            groups.append([alias])
    for group in groups:
        if len(group) < 2:
            continue
        answer = answers[tuple(group)]
        name = '.'.join(group)
        capture_.merged_workers[name] = dict(
            members=group,
            python=capture_.extra_workers[group[0]].python,
            resolved=answer['resolved'],
        )
        for key, alias in list(capture_.block_workers.items()):
            if alias in group:
                capture_.block_workers[key] = name
        for alias in group:
            capture_.extra_workers.pop(alias)
        saved = answer.get('saved_bytes') or 0
        capture_.notes.append(
            f'Python workers {", ".join(group)} resolve to the same package versions: the '
            f'image builds one environment for them ({name})'
            + (f', {round(saved / 1e6)} MB less,' if saved >= 1e6 else ',')
            + ' and runs their blocks in one process.'
        )


def export_time() -> str:
    """
    When the export was made: SOURCE_DATE_EPOCH when it is set, as reproducible builds do
    (the same sources and locks then give the same files, byte for byte), else now.
    """
    epoch = os.getenv('SOURCE_DATE_EPOCH')
    moment = (datetime.fromtimestamp(int(epoch), tz=timezone.utc) if epoch and epoch.isdigit()
              else datetime.now(timezone.utc))
    return moment.isoformat(timespec='seconds')


def _image_python(capture_: Capture) -> str:
    return (capture_.environment.python if capture_.environment is not None
            else f'{sys.version_info.major}.{sys.version_info.minor}')


def _check_extra_workers(capture_: Capture, problems: List[str]) -> None:
    """
    Each extra Python worker builds from its uv.lock: it needs a lock. A worker on another
    Python than the image's gets that Python from uv in the image (_worker_installs).
    """
    image_python = _image_python(capture_)
    for alias, worker in sorted(capture_.extra_workers.items()):
        if not (Path(worker.definition) / 'uv.lock').is_file():
            problems.append(
                f'Python worker {alias} has no uv.lock: run uv lock in '
                f'{worker.relative_definition()}; the image installs exactly what it locks.'
            )
        elif worker.python != image_python:
            capture_.notes.append(
                f'Python worker {alias} runs on Python {worker.python}, the image\'s Python '
                f'is {image_python}: the image installs Python {worker.python} with uv for it.'
            )


def _shared_environment(environments: Dict[str, Any], problems: List[str]):
    """
    The one environment the exported pipelines run in. A service image has one Python
    environment, so pipelines that declare different ones are exported separately.
    """
    declared = {uuid: env for uuid, env in environments.items() if env is not None}
    if not declared:
        return None
    if len(declared) < len(environments) or len(set(declared.values())) > 1:
        described = ', '.join(
            f'{uuid} ({kind})' for uuid, kind in (
                (uuid, 'its own environment' if env else "Mage's packages")
                for uuid, env in environments.items()
            )
        )
        problems.append(
            'The pipelines run in different Python environments and a service has one: '
            f'{described}. Export them as separate services.'
        )
        return None
    return next(iter(declared.values()))


def _apply_environment(capture_: Capture) -> None:
    """
    Pins the packages of the pipeline environment over the versions resolved from Mage's
    own: the blocks run with the environment's packages in Mage, so the service does too.
    The environment is built first when it does not exist yet.
    """
    from mage_ai.data_preparation import environments

    environment = capture_.environment
    try:
        environments.ensure(environment, log=lambda _line: None)
    except environments.PipelineEnvironmentError as error:
        raise ExportError([f'Building the pipeline environment failed: {error}'])
    marker = json.loads((environment.directory / environments.MARKER).read_text())
    for line in marker.get('packages') or []:
        match = re.match(r'\s*([A-Za-z0-9][A-Za-z0-9._-]*)==([^\s;]+)\s*$', line)
        if match is None:
            capture_.notes.append(
                f'The pipeline environment installs {line.strip()}, which is not a pinned '
                'release; add it to the project requirements.txt if the blocks need it.'
            )
            continue
        name = match.group(1).lower().replace('_', '-')
        if name not in EXCLUDED_DISTRIBUTIONS:
            capture_.requirements[name] = match.group(2)
    capture_.requirements = dict(sorted(capture_.requirements.items()))
    capture_.notes.append(
        f'The Python blocks run in the pipeline environment {environment.directory.name} '
        f'(Python {environment.python}); the image installs its packages.'
    )


# Where the image keeps the virtual environments of extra Python workers: workers/<alias>/
# in the service directory, beside the worker's pyproject.toml and uv.lock, so an export
# runs with the engine outside a container too (uv sync in that folder).
SERVICE_DIR = '/srv/mage-service'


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


def _models(capture_: Capture, options: List[str]) -> List[Tuple[str, str]]:
    """The models from --model, and those the code loads with literal names and uris."""
    from mage_ai.pipeline_services import model_export

    problems = []
    explicit: Dict[str, str] = {}
    for option in options:
        try:
            name, uri = model_export.parse_model_option(option)
        except ValueError as error:
            problems.append(str(error))
            continue
        explicit[name] = uri
    detected: Dict[str, str] = {}
    for path in sorted(capture_.files):
        if path.suffix != '.py':
            continue
        for name, uri in model_export.detect(path):
            where = path.relative_to(capture_.project)
            if name in explicit:
                continue
            if name in detected and detected[name] != uri:
                problems.append(
                    f'Model {name} is loaded with two uris, {detected[name]} and {uri} (in '
                    f'{where}); choose one with --model {name}=<uri>.'
                )
                continue
            if name not in detected:
                capture_.notes.append(f'Model {name} ({uri}) is loaded in {where}; it is embedded.')
            detected[name] = uri
    if problems:
        raise ExportError(problems)
    chosen = {**detected, **explicit}
    return sorted(chosen.items())


def _mage_version() -> str:
    try:
        return importlib.metadata.version('mage-ml')
    except importlib.metadata.PackageNotFoundError:
        return 'unknown'


def _pipeline_entry(pipeline, project: Path, repo_config, capture_: Capture,
                    problems: List[str], max_runs: Optional[int]) -> Optional[Dict]:
    prefix = f'Pipeline {pipeline.uuid}'
    if str(pipeline.type) in ('streaming', 'PipelineType.STREAMING'):
        return _stream_pipeline_entry(pipeline, project, repo_config, capture_, problems)
    if str(pipeline.type) not in ('python', 'PipelineType.PYTHON'):
        problems.append(
            f'{prefix} is a {pipeline.type} pipeline; services run batch and streaming pipelines.'
        )
        return None
    blocks = []
    conditionals: Dict[str, Dict] = {}
    for block in pipeline.blocks_by_uuid.values():
        entry = _block_entry(pipeline, block, project, repo_config, capture_, problems,
                             conditionals)
        if entry is not None:
            blocks.append(entry)
    # Upstream blocks that were left out (notebook blocks) are not dependencies.
    kept = {b['uuid'] for b in blocks}
    for entry in blocks:
        entry['upstream'] = [u for u in entry['upstream'] if u in kept]
    concurrency = (getattr(pipeline, 'concurrency_config', None) or {})
    limit = max_runs or concurrency.get('pipeline_run_limit_all_triggers') or \
        concurrency.get('pipeline_run_limit') or 1
    pipeline_entry = dict(
        uuid=pipeline.uuid,
        name=pipeline.name or pipeline.uuid,
        description=pipeline.description or None,
        max_concurrent_runs=int(limit),
        variables=_json_safe(getattr(pipeline, 'variables', None) or {}),
        blocks=blocks,
        triggers=_triggers(pipeline, capture_.notes, problems),
    )
    if conditionals:
        pipeline_entry['conditionals'] = list(conditionals.values())
    return pipeline_entry


# Stream connectors services run, by Mage's connector_type: the manifest kind.
STREAM_SOURCES = {
    'kafka': 'kafka', 'webhook': 'http', 'rabbitmq': 'rabbitmq', 'ibm_mq': 'ibm_mq',
    # Amplitude's Webhooks destination: one event per request, retried for hours, with the
    # event's uuid in the body.
    'amplitude': 'http',
    # Read through Event Hubs' Kafka endpoint.
    'azure_event_hub': 'kafka',
    # nats is Mage's name (the block templates, the executor); nats_js an older alias.
    'nats': 'nats', 'nats_js': 'nats', 'mongodb': 'mongodb',
    # Changes by logical replication.
    'postgres': 'postgres',
    # Changes from the binary log (ADR-0048).
    'mysql': 'mysql',
    'amazon_sqs': 'sqs', 'google_cloud_pubsub': 'pubsub', 'activemq': 'activemq',
}
STREAM_SINKS = {
    'kafka': 'kafka', 'dummy': 'stdout', 'http': 'http', 'feast': 'feast', 'rabbitmq': 'rabbitmq',
    'ibm_mq': 'ibm_mq', 'object_storage': 'object_storage', 'amazon_s3': 'object_storage',
    'google_cloud_storage': 'object_storage', 'postgres': 'postgres',
    'clickhouse': 'clickhouse', 'nats': 'nats', 'nats_js': 'nats', 'mongodb': 'mongodb',
    'google_cloud_pubsub': 'pubsub', 'activemq': 'activemq',
    'elasticsearch': 'search', 'opensearch': 'search', 'influxdb': 'influxdb',
    # Amplitude's Batch Event Upload API: rows as events or user properties.
    'amplitude': 'amplitude',
    'iceberg': 'iceberg',
}
# Engine features (cargo) by manifest kind, for the connectors that are optional.
ENGINE_FEATURES = {
    'kafka': 'kafka', 'rabbitmq': 'rabbitmq', 'ibm_mq': 'ibm-mq',
    'object_storage': 'object-store', 'postgres': 'postgres', 'clickhouse': 'clickhouse',
    'nats': 'nats', 'mongodb': 'mongodb', 'sqs': 'sqs',
    'pubsub': 'pubsub', 'activemq': 'activemq', 'search': 'search', 'influxdb': 'influxdb',
    'iceberg': 'iceberg', 'mysql': 'mysql',
}
# What the ClickHouse sink takes from the export config of MageML's sink, besides its
# io_config.yaml profile.
CLICKHOUSE_EXPORT_SETTINGS = {
    'table_name', 'database', 'auto_clean_name', 'case_sensitive', 'allow_reserved_words',
}
# MageML's PostgreSQL stream sink settings, and TLS.
POSTGRES_SINK_SETTINGS = {
    'host', 'port', 'database', 'username', 'password', 'schema', 'table',
    'unique_constraints', 'unique_conflict_method', 'auto_clean_name', 'case_sensitive',
    'allow_reserved_words', 'sslmode', 'sslrootcert', 'connect_timeout', 'history', 'mirror',
}
# MageML's PostgreSQL change capture source, and the root certificate services also take.
POSTGRES_SOURCE_SETTINGS = {
    'host', 'port', 'database', 'user', 'password', 'replication_slot', 'publication_name',
    'tables', 'create_slot', 'batch_size', 'batch_timeout', 'start_lsn', 'connect_timeout',
    'sslmode', 'sslrootcert', 'snapshot',
}
MYSQL_SOURCE_SETTINGS = {
    'host', 'port', 'database', 'user', 'username', 'password', 'tables', 'server_id',
    'snapshot', 'sslmode', 'sslrootcert', 'connect_timeout', 'batch_size', 'batch_timeout',
}
# Object storage sinks: the generic one, and Mage's S3 and GCS sinks, which name a bucket.
OBJECT_STORAGE_SETTINGS = {
    'url', 'format', 'date_partition_format', 'endpoint_url', 'region', 'buffer_size_mb',
    'buffer_timeout_seconds',
}
MAGE_OBJECT_SINK_SETTINGS = {
    'bucket', 'prefix', 'file_type', 'buffer_size_mb', 'buffer_timeout_seconds',
    'date_partition_format', 'path_to_credentials_json_file',
}
IBM_MQ_SETTINGS = {
    'queue_manager', 'channel', 'connection_name', 'host', 'port', 'queue', 'user', 'password',
    'application_name', 'cipher_spec', 'key_repository', 'certificate_label',
}
IBM_MQ_SOURCE_SETTINGS = IBM_MQ_SETTINGS | {'connections', 'batch_size', 'batch_timeout'}
# IBM's redistributable MQ client for exported images: Linux x86-64 only (IBM publishes no
# arm64 one). Pinned and checked.
IBM_MQ_CLIENT_VERSION = '9.4.5.1'
IBM_MQ_CLIENT_SHA256 = 'd01fa65721639040755ab155291d1f6327bd429e4f503748abe0f3b3a04fa853'
IBM_MQ_CLIENT_URL = (
    'https://public.dhe.ibm.com/ibmdl/export/pub/software/websphere/messaging/mqdev/redist/'
    f'{IBM_MQ_CLIENT_VERSION}-IBM-MQC-Redist-LinuxX64.tar.gz'
)
# Mage's RabbitMQ settings the engine's connector reads.
RABBITMQ_SETTINGS = {
    'connection_host', 'connection_port', 'queue_name', 'username', 'password',
    'amqp_url_virtual_host', 'url_protocol',
}
RABBITMQ_SOURCE_SETTINGS = RABBITMQ_SETTINGS | {
    'prefetch_count', 'batch_size', 'batch_timeout', 'configure_consume', 'consume_config',
}
RABBITMQ_SINK_SETTINGS = RABBITMQ_SETTINGS | {'exchange', 'routing_key'}
FEAST_SINK_SETTINGS = {
    'url', 'push_source_name', 'to', 'headers', 'timeout_seconds', 'allow_private',
}
HTTP_SINK_SETTINGS = {'url', 'headers', 'timeout_seconds', 'format', 'allow_private'}
AMPLITUDE_SINK_SETTINGS = {
    'api_key', 'region', 'url', 'event_type', 'user_properties', 'columns', 'key_columns',
    'min_id_length', 'timeout_seconds', 'allow_private',
}
AMPLITUDE_COLUMN_FIELDS = {'user_id', 'device_id', 'time', 'insert_id'}
# Header names whose values are credentials: written as env_var() references.
CREDENTIAL_HEADER = re.compile(r'auth|token|key|secret|password|cookie', re.IGNORECASE)
# What comes next, for the message that names an unsupported connector.
STREAM_PLANNED = 'Kinesis and Pulsar come next'
# A webhook source's settings: requests signed with an HMAC of the body, and how long a
# caller waits and a retry's key is remembered.
WEBHOOK_SETTINGS = {
    'signature', 'answer_within_seconds', 'dedupe_window_seconds',
    # The message field that identifies a request without an Idempotency-Key header.
    'idempotency_key_field',
}
SIGNATURE_SETTINGS = {'header', 'prefix', 'secret'}
# Mage's Kafka settings the engine's connector reads; others stop the export, as Mage's own
# settings class refuses unknown keys.
KAFKA_SETTINGS = {
    'bootstrap_server', 'bootstrap_servers', 'security_protocol', 'sasl_config', 'ssl_config',
    'api_version', 'librdkafka',
    # IBM Event Streams' service credentials JSON, which stands for the brokers and sign-in.
    'event_streams_credentials',
}
KAFKA_SOURCE_SETTINGS = KAFKA_SETTINGS | {
    'topic', 'topics', 'consumer_group', 'auto_offset_reset', 'batch_size', 'timeout_ms',
    'include_metadata', 'serde_config', 'offset', 'max_partition_fetch_bytes',
    # at_least_once (the default) or exactly_once: in Kafka or PostgreSQL transactions.
    'delivery',
    # A bounded stream: end, or a time in milliseconds; the stream ends once read to it.
    'stop_at',
}
KAFKA_SINK_SETTINGS = KAFKA_SETTINGS | {'topic', 'batch_size', 'timeout_ms'}
SASL_SETTINGS = {'mechanism', 'username', 'password'}
SSL_SETTINGS = {'cafile', 'certfile', 'keyfile', 'password', 'check_hostname'}
# Settings that hold secrets: written as env_var() references, never as values.
SECRET_SETTINGS = {
    ('sasl_config', 'password'), ('ssl_config', 'password'), ('signature', 'secret'),
    ('serde_config', 'schema_registry_password'),
}
# Top-level settings that hold secrets (RabbitMQ's password).
SECRET_KEYS = {'password'}


def compile_stream_config(text: str, variables: Dict) -> Dict:
    """
    A stream block's YAML settings with env_var() and mage_secret_var() kept as references
    the engine fills in at run time. variables() reads the pipeline's variables, as Mage does.
    Raises ValueError for templates a service can't fill in.
    """
    import jinja2
    import yaml

    def unsupported(name):
        def function(*args, **kwargs):
            raise ValueError(
                f'it uses {name}(), which services can\'t fill in for stream connectors; read '
                'the value with env_var() and set it in the service\'s environment.'
            )
        return function

    environment = jinja2.Environment(undefined=jinja2.StrictUndefined)
    try:
        rendered = environment.from_string(text).render(
            env_var=_variable_mark,
            mage_secret_var=lambda name: _variable_mark(secret_variable_name(name)),
            **_cloud_secret_marks(),
            variables=lambda name: (variables or {}).get(name),
            json_value=unsupported('json_value'),
        )
    except jinja2.TemplateError as error:
        raise ValueError(f'it has a template services can\'t fill in: {error}')
    try:
        config = yaml.safe_load(rendered)
    except yaml.YAMLError as error:
        raise ValueError(f'its YAML is not valid: {error}')
    if not isinstance(config, dict):
        raise ValueError('its settings are not a YAML mapping.')
    return _io_config_parts(config)


def _literal(value) -> bool:
    """A setting written as a value, not as a reference to the environment."""
    return value not in (None, '') and not (isinstance(value, dict) and '$parts' in value)


def _kafka_settings(config: Dict, allowed: Set[str], where: str,
                    problems: List[str]) -> Dict:
    unknown = sorted(set(config) - allowed)
    if unknown:
        problems.append(f'{where}: unknown Kafka settings {", ".join(unknown)}.')
    for section, keys in (('sasl_config', SASL_SETTINGS), ('ssl_config', SSL_SETTINGS)):
        value = config.get(section)
        if value is None:
            continue
        if not isinstance(value, dict):
            problems.append(f'{where}: {section} must be a mapping.')
            continue
        extra = sorted(set(value) - keys)
        if extra:
            problems.append(
                f'{where}: {section} settings {", ".join(extra)} are not supported by services '
                'yet (OAuth sign-in comes later).'
            )
    if _literal(config.get('event_streams_credentials')):
        problems.append(
            f"{where}: event_streams_credentials is written in the file; use "
            f"\"{{{{ env_var('NAME') }}}}\" and set NAME to the service credentials JSON in the "
            "service's environment."
        )
    for section, key in SECRET_SETTINGS:
        if _literal((config.get(section) or {}).get(key)):
            problems.append(
                f"{where}: {section}.{key} is written in the file; use "
                f"\"{{{{ env_var('NAME') }}}}\" and set NAME in the service's environment."
            )
    settings = {k: v for k, v in config.items() if k not in ('batch_size', 'timeout_ms')}
    if 'max_partition_fetch_bytes' in settings:
        extra = dict(settings.get('librdkafka') or {})
        extra['max.partition.fetch.bytes'] = settings.pop('max_partition_fetch_bytes')
        settings['librdkafka'] = extra
    # librdkafka finds the broker's protocol version itself.
    settings.pop('api_version', None)
    return settings


def _webhook_settings(config: Dict, where: str, problems: List[str]) -> Dict:
    unknown = sorted(set(config) - WEBHOOK_SETTINGS)
    if unknown:
        problems.append(f'{where}: unknown webhook settings {", ".join(unknown)}.')
    signature = config.get('signature')
    if signature is not None:
        if not isinstance(signature, dict):
            problems.append(f'{where}: signature must be a mapping (header, prefix, secret).')
        else:
            extra = sorted(set(signature) - SIGNATURE_SETTINGS)
            if extra:
                problems.append(f'{where}: unknown signature settings {", ".join(extra)}.')
            secret = signature.get('secret')
            if not secret:
                problems.append(f'{where}: signature needs a secret.')
            elif _literal(secret):
                problems.append(
                    f"{where}: signature.secret is written in the file; use "
                    f"\"{{{{ env_var('NAME') }}}}\" and set NAME in the service's environment."
                )
    for key in ('answer_within_seconds', 'dedupe_window_seconds'):
        value = config.get(key)
        if value is not None and not (isinstance(value, int) and value > 0):
            problems.append(f'{where}: {key} must be a whole number of seconds above 0.')
    field = config.get('idempotency_key_field')
    if field is not None and not (isinstance(field, str) and field.strip()):
        problems.append(f'{where}: idempotency_key_field must name a field of the messages.')
    return {k: v for k, v in config.items() if k in WEBHOOK_SETTINGS}


def _http_sink_settings(config: Dict, where: str, problems: List[str]) -> Dict:
    unknown = sorted(set(config) - HTTP_SINK_SETTINGS)
    if unknown:
        problems.append(f'{where}: unknown HTTP sink settings {", ".join(unknown)}.')
    url = config.get('url')
    if not url:
        problems.append(f'{where}: an HTTP sink needs a url.')
    elif isinstance(url, str) and not url.startswith(('https://', 'http://')):
        problems.append(f'{where}: the url must start with https:// or http://.')
    headers = config.get('headers') or {}
    if not isinstance(headers, dict):
        problems.append(f'{where}: headers must be a mapping of names to values.')
        headers = {}
    for name, value in headers.items():
        if CREDENTIAL_HEADER.search(str(name)) and _literal(value):
            problems.append(
                f"{where}: the {name} header is written in the file; use "
                f"\"{{{{ env_var('NAME') }}}}\" and set NAME in the service's environment."
            )
    if config.get('format') not in (None, 'json', 'ndjson'):
        problems.append(f"{where}: format is json (an array per batch) or ndjson.")
    return {k: v for k, v in config.items() if k in HTTP_SINK_SETTINGS}


def _amplitude_sink_settings(config: Dict, where: str, problems: List[str]) -> Dict:
    unknown = sorted(set(config) - AMPLITUDE_SINK_SETTINGS)
    if unknown:
        problems.append(f'{where}: unknown Amplitude sink settings {", ".join(unknown)}.')
    if not config.get('api_key'):
        problems.append(f"{where}: an Amplitude sink needs api_key, the project's API key.")
    elif _literal(config.get('api_key')):
        problems.append(
            f"{where}: api_key is written in the file; use "
            f"\"{{{{ env_var('AMPLITUDE_API_KEY') }}}}\" and set it in the service's "
            'environment.'
        )
    region = config.get('region') or 'US'
    if isinstance(region, str) and region.upper() not in ('US', 'EU'):
        problems.append(f'{where}: region is US or EU.')
    columns = config.get('columns') or {}
    if not isinstance(columns, dict) or set(columns) - AMPLITUDE_COLUMN_FIELDS:
        problems.append(
            f'{where}: columns maps user_id, device_id, time or insert_id to a column, such '
            'as {user_id: customer_id, time: created_at}.'
        )
    if not isinstance(config.get('key_columns') or [], list):
        problems.append(f'{where}: key_columns is a list of columns.')
    if isinstance(config.get('region'), str):
        config = dict(config, region=config['region'].upper())
    return {k: v for k, v in config.items() if k in AMPLITUDE_SINK_SETTINGS}


def _rabbitmq_connector(block, role: str, config: Dict, where: str,
                        problems: List[str]) -> Dict:
    allowed = RABBITMQ_SOURCE_SETTINGS if role == 'source' else RABBITMQ_SINK_SETTINGS
    unknown = sorted(set(config) - allowed)
    if unknown:
        problems.append(f'{where}: unknown RabbitMQ settings {", ".join(unknown)}.')
    if not config.get('connection_host'):
        problems.append(f'{where}: RabbitMQ settings need connection_host.')
    if role == 'source' and not config.get('queue_name'):
        problems.append(f'{where}: a RabbitMQ source needs queue_name.')
    if _literal(config.get('password')) and config.get('password') != 'guest':
        problems.append(
            f"{where}: password is written in the file; use "
            f"\"{{{{ env_var('NAME') }}}}\" and set NAME in the service's environment."
        )
    if (config.get('consume_config') or {}).get('auto_ack'):
        problems.append(
            f'{where}: consume_config.auto_ack acknowledges messages as they arrive, before '
            'any sink took them; services acknowledge after the sinks, so remove it.'
        )
    settings = {k: v for k, v in config.items() if k in RABBITMQ_SETTINGS
                or k in ('prefetch_count', 'exchange', 'routing_key')}
    connector = dict(name=block.uuid, kind='rabbitmq', config=settings)
    if role == 'source':
        # Mage's RabbitMQ source batches by count and seconds.
        if config.get('batch_size'):
            connector['batch_size'] = config['batch_size']
        if config.get('batch_timeout'):
            connector['timeout_ms'] = int(float(config['batch_timeout']) * 1000)
    return connector


NATS_SETTINGS = {'server_url', 'subject', 'stream_name', 'nkeys_seed_str', 'user_credentials',
                 'use_tls', 'ssl_config'}
NATS_SOURCE_SETTINGS = NATS_SETTINGS | {'consumer_name', 'batch_size', 'timeout', 'ack_wait',
                                        'consumer_type', 'use_queue_group'}
NATS_SINK_SETTINGS = NATS_SETTINGS | {'timeout'}


def _nats_connector(block, role: str, config: Dict, where: str, problems: List[str]) -> Dict:
    """MageML's NATS JetStream source (a durable pull consumer) and sink."""
    allowed = NATS_SOURCE_SETTINGS if role == 'source' else NATS_SINK_SETTINGS
    unknown = sorted(set(config) - allowed)
    if unknown:
        problems.append(f'{where}: unknown NATS settings {", ".join(unknown)}.')
    for key in ('server_url', 'subject') + (('stream_name',) if role == 'source' else ()):
        if not config.get(key):
            problems.append(f'{where}: NATS settings need {key}.')
    credentials = config.get('user_credentials')
    secrets = [config.get('nkeys_seed_str')]
    if isinstance(credentials, (list, tuple)) and len(credentials) == 2:
        secrets.append(credentials[1])
    if any(_literal(secret) for secret in secrets):
        problems.append(
            f"{where}: a NATS password or seed is written in the file; use "
            f"\"{{{{ env_var('NAME') }}}}\" and set NAME in the service's environment."
        )
    if role == 'source' and str(config.get('consumer_type') or 'PULL').upper() != 'PULL':
        problems.append(
            f'{where}: services read NATS with a pull consumer; remove consumer_type: PUSH '
            '(the same durable consumer cannot be both).'
        )
    settings = {k: v for k, v in config.items() if k in NATS_SETTINGS
                or (role == 'source' and k in ('consumer_name', 'ack_wait'))}
    connector = dict(name=block.uuid, kind='nats', config=settings)
    if role == 'source':
        if config.get('batch_size'):
            connector['batch_size'] = config['batch_size']
        if config.get('timeout'):
            connector['timeout_ms'] = int(float(config['timeout']) * 1000)
    return connector


MONGODB_SOURCE_SETTINGS = {'connection_str', 'database', 'collection', 'batch_size', 'pipeline',
                           'operation_time', 'start_after', 'full_document',
                           'checkpoint_collection'}
MONGODB_SINK_SETTINGS = {'connection_string', 'database_name', 'collection_name',
                         'unique_constraints'}


def _mongodb_connector(block, role: str, config: Dict, where: str,
                       problems: List[str]) -> Dict:
    """MageML's MongoDB change stream source and collection sink."""
    allowed = MONGODB_SOURCE_SETTINGS if role == 'source' else MONGODB_SINK_SETTINGS
    unknown = sorted(set(config) - allowed)
    if unknown:
        problems.append(f'{where}: unknown MongoDB settings {", ".join(unknown)}.')
    url_key = 'connection_str' if role == 'source' else 'connection_string'
    required = (url_key, 'database') if role == 'source' else (
        url_key, 'database_name', 'collection_name')
    for key in required:
        if not config.get(key):
            problems.append(f'{where}: MongoDB settings need {key}.')
    url = config.get(url_key)
    if _literal(url) and isinstance(url, str) and re.search(r'://[^/@]+:[^/@]*@', url):
        problems.append(
            f"{where}: {url_key} holds a password written in the file; use "
            f"\"{{{{ env_var('NAME') }}}}\" and set NAME in the service's environment."
        )
    settings = {k: v for k, v in config.items() if k in allowed and k != 'batch_size'}
    connector = dict(name=block.uuid, kind='mongodb', config=settings)
    if role == 'source' and config.get('batch_size'):
        connector['batch_size'] = config['batch_size']
    return connector


def _ibm_mq_connector(block, role: str, config: Dict, where: str,
                      problems: List[str]) -> Dict:
    allowed = IBM_MQ_SOURCE_SETTINGS if role == 'source' else IBM_MQ_SETTINGS
    unknown = sorted(set(config) - allowed)
    if unknown:
        problems.append(f'{where}: unknown IBM MQ settings {", ".join(unknown)}.')
    if not config.get('channel'):
        problems.append(f'{where}: IBM MQ settings need channel.')
    if not config.get('queue'):
        problems.append(f'{where}: IBM MQ settings need queue.')
    if not (config.get('connection_name') or config.get('host')):
        problems.append(f'{where}: IBM MQ settings need connection_name (host(port)) or host.')
    if bool(config.get('cipher_spec')) != bool(config.get('key_repository')):
        problems.append(f'{where}: IBM MQ TLS needs both cipher_spec and key_repository.')
    if _literal(config.get('password')):
        problems.append(
            f"{where}: password is written in the file; use "
            f"\"{{{{ env_var('NAME') }}}}\" and set NAME in the service's environment."
        )
    settings = {k: v for k, v in config.items()
                if k in IBM_MQ_SETTINGS or k == 'connections'}
    connector = dict(name=block.uuid, kind='ibm_mq', config=settings)
    if role == 'source':
        if config.get('batch_size'):
            connector['batch_size'] = config['batch_size']
        if config.get('batch_timeout'):
            connector['timeout_ms'] = int(float(config['batch_timeout']) * 1000)
    return connector


def _object_storage_connector(block, connector_type: str, config: Dict, where: str,
                              problems: List[str]) -> Dict:
    """
    One object per batch: the generic sink names a url; Mage's amazon_s3 and
    google_cloud_storage sinks a bucket and prefix. Their buffer settings become the stream's
    batch size and wait, so objects hold what Mage's buffers held, and a batch is
    acknowledged only once its object is written.
    """
    if connector_type == 'object_storage':
        allowed = OBJECT_STORAGE_SETTINGS
    else:
        allowed = MAGE_OBJECT_SINK_SETTINGS
    unknown = sorted(set(config) - allowed)
    if unknown:
        problems.append(f'{where}: unknown object storage settings {", ".join(unknown)}.')
    settings = {}
    if connector_type == 'object_storage':
        if not config.get('url'):
            problems.append(f'{where}: object storage needs url, such as s3://bucket/prefix.')
        settings.update({k: config[k] for k in ('url', 'format', 'date_partition_format',
                                                 'endpoint_url', 'region') if config.get(k)})
    else:
        if not config.get('bucket'):
            problems.append(f'{where}: {connector_type} needs bucket.')
        scheme = 's3' if connector_type == 'amazon_s3' else 'gs'
        prefix = str(config.get('prefix') or '').strip('/')
        settings['url'] = f'{scheme}://{config.get("bucket")}' + (f'/{prefix}' if prefix else '')
        file_type = str(config.get('file_type') or 'parquet').lower()
        if file_type in ('json', 'jsonl'):
            settings['format'] = 'jsonl'
        elif file_type == 'parquet':
            settings['format'] = 'parquet'
        else:
            problems.append(
                f'{where}: file_type {file_type} would change values (CSV has no types); '
                'services write parquet or json.'
            )
        if config.get('date_partition_format'):
            settings['date_partition_format'] = config['date_partition_format']
        if config.get('path_to_credentials_json_file'):
            problems.append(
                f'{where}: path_to_credentials_json_file names a file on this machine; set '
                "GOOGLE_APPLICATION_CREDENTIALS (or use the platform's identity) in the "
                "service's environment instead."
            )
    if str(settings.get('format', 'parquet')) not in ('parquet', 'jsonl'):
        problems.append(f'{where}: format is parquet or jsonl.')
    connector = dict(name=block.uuid, kind='object_storage', config=settings)
    if config.get('buffer_size_mb'):
        connector['buffer_bytes'] = int(float(config['buffer_size_mb']) * 1024 * 1024)
    if config.get('buffer_timeout_seconds'):
        connector['buffer_ms'] = int(float(config['buffer_timeout_seconds']) * 1000)
    return connector


def _postgres_sink_settings(config: Dict, where: str, problems: List[str]) -> Dict:
    unknown = sorted(set(config) - POSTGRES_SINK_SETTINGS)
    if unknown:
        problems.append(f'{where}: unknown PostgreSQL settings {", ".join(unknown)}.')
    for key in ('host', 'database', 'username', 'table'):
        if not config.get(key):
            problems.append(f'{where}: PostgreSQL settings need {key}.')
    if _literal(config.get('password')):
        problems.append(
            f"{where}: password is written in the file; use "
            f"\"{{{{ env_var('NAME') }}}}\" and set NAME in the service's environment."
        )
    method = str(config.get('unique_conflict_method') or 'IGNORE').upper()
    if method not in ('IGNORE', 'UPDATE'):
        problems.append(f'{where}: unique_conflict_method is IGNORE or UPDATE.')
    history = config.get('history')
    if history is not None:
        key = history.get('key') if isinstance(history, dict) else None
        keys = [key] if isinstance(key, str) else key
        if not isinstance(keys, list) or not keys or not all(
            isinstance(k, str) and k for k in keys
        ):
            problems.append(
                f'{where}: history is {{key: [id], time: _mage_commit_time}}, the columns of a '
                "row's key and the field its version starts at."
            )
        if config.get('unique_constraints'):
            problems.append(f'{where}: history keeps every version of a key; it takes no '
                            'unique_constraints.')
    mirror = config.get('mirror')
    if mirror is not None:
        key = mirror.get('key') if isinstance(mirror, dict) else None

        def columns(value) -> bool:
            value = [value] if isinstance(value, str) else value
            return isinstance(value, list) and bool(value) and all(
                isinstance(c, str) and c for c in value
            )

        if not (columns(key) or (isinstance(key, dict) and key and all(
            columns(v) for v in key.values()
        ))):
            problems.append(
                f'{where}: mirror is {{key: [id], deletes: delete}}, or key by table: '
                '{orders: [order_id]}.'
            )
        if isinstance(mirror, dict) and mirror.get('deletes', 'delete') not in ('delete', 'soft'):
            problems.append(f'{where}: mirror deletes is delete or soft.')
        if history is not None or config.get('unique_constraints'):
            problems.append(f'{where}: mirror upserts by its own key; it takes no history or '
                            'unique_constraints.')
    return {k: v for k, v in config.items() if k in POSTGRES_SINK_SETTINGS}


SQS_SOURCE_SETTINGS = {
    'queue_name', 'queue_url', 'batch_size', 'wait_time_seconds', 'serde_config',
    'message_deletion_method', 'receivers', 'visibility_timeout', 'region', 'endpoint_url',
}


def _sqs_connector(block, config: Dict, where: str, problems: List[str]) -> Dict:
    """MageML's Amazon SQS source; services delete each message after the sinks."""
    unknown = sorted(set(config) - SQS_SOURCE_SETTINGS)
    if unknown:
        problems.append(f'{where}: unknown SQS settings {", ".join(unknown)}.')
    if not (config.get('queue_name') or config.get('queue_url')):
        problems.append(f'{where}: SQS settings need queue_name or queue_url.')
    if str(config.get('message_deletion_method') or '').upper() == 'MANUAL':
        problems.append(
            f'{where}: message_deletion_method MANUAL hands blocks the messages to delete; a '
            'service deletes each message once every sink took it. Remove the setting.'
        )
    method = str((config.get('serde_config') or {}).get('serialization_method') or 'JSON')
    if method.upper() not in ('JSON', 'RAW_VALUE'):
        problems.append(f'{where}: SQS messages are JSON or RAW_VALUE, not {method}.')
    settings = {k: v for k, v in config.items()
                if k in SQS_SOURCE_SETTINGS
                and k not in ('batch_size', 'message_deletion_method')}
    connector = dict(name=block.uuid, kind='sqs', config=settings)
    if config.get('batch_size'):
        connector['batch_size'] = config['batch_size']
    return connector


PUBSUB_SETTINGS = {'project_id', 'topic_id', 'pubsub_emulator_host'}
PUBSUB_SOURCE_SETTINGS = PUBSUB_SETTINGS | {
    'subscription_id', 'batch_size', 'timeout', 'receivers', 'ack_deadline',
}


ACTIVEMQ_SETTINGS = {'connection_host', 'connection_port', 'queue_name', 'username',
                     'password'}
ACTIVEMQ_SOURCE_SETTINGS = ACTIVEMQ_SETTINGS | {
    'configure_consume', 'batch_size', 'batch_timeout', 'prefetch',
}


SEARCH_SETTINGS = {
    'elasticsearch': {'host', 'index_name', 'verify_certs', 'api_key', 'ca_cert', '_id',
                      '_op_type', '_source'},
    'opensearch': {'host', 'index_name', 'verify_certs', 'http_auth', 'ca_cert', '_id',
                   '_op_type', '_source', 'region', 'aws_service'},
}


def _search_connector(block, connector_type: str, config: Dict, where: str,
                      problems: List[str]) -> Dict:
    """MageML's Elasticsearch and OpenSearch sinks, through the bulk API."""
    allowed = SEARCH_SETTINGS[connector_type]
    label = 'OpenSearch' if connector_type == 'opensearch' else 'Elasticsearch'
    unknown = sorted(set(config) - allowed)
    if unknown:
        problems.append(f'{where}: unknown {label} settings {", ".join(unknown)}.')
    for key in ('host', 'index_name'):
        if not config.get(key):
            problems.append(f'{where}: {label} settings need {key}.')
    if _literal(config.get('api_key')):
        problems.append(
            f"{where}: api_key is written in the file; use \"{{{{ env_var('NAME') }}}}\" and "
            "set NAME in the service's environment."
        )
    auth = config.get('http_auth')
    if _literal(auth) and isinstance(auth, str) and auth != '@awsauth':
        problems.append(
            f"{where}: http_auth holds a password written in the file; use "
            f"\"{{{{ env_var('NAME') }}}}\" and set NAME in the service's environment."
        )
    ca_cert = config.get('ca_cert')
    if _literal(ca_cert) and isinstance(ca_cert, str) and '-----BEGIN' not in ca_cert:
        problems.append(
            f'{where}: ca_cert names a file on this machine; pass the PEM through an '
            "environment variable (\"{{{{ env_var('NAME') }}}}\") instead."
        )
    if str(config.get('_op_type') or 'index') not in ('index', 'create', 'update'):
        problems.append(f'{where}: _op_type is index, create or update.')
    settings = {k: v for k, v in config.items() if k in allowed}
    settings['engine'] = connector_type
    return dict(name=block.uuid, kind='search', config=settings)


INFLUXDB_SETTINGS = {'url', 'token', 'org', 'bucket', 'measurement', 'batch_size', 'timeout_ms'}


ICEBERG_SETTINGS = {'catalog', 'table', 'create_table', 'columns', 'partition_by',
                    'expire_snapshots'}
# Catalog properties that hold credentials (a catalog may also vend the storage's).
ICEBERG_SECRETS = re.compile(r'token|credential|secret|password|key', re.IGNORECASE)


def _iceberg_connector(block, config: Dict, where: str, problems: List[str]) -> Dict:
    """MageML's Iceberg sink, through a REST catalog (ADR-0042)."""
    unknown = sorted(set(config) - ICEBERG_SETTINGS)
    if unknown:
        problems.append(f'{where}: unknown Iceberg settings {", ".join(unknown)}.')
    catalog = config.get('catalog')
    if not isinstance(catalog, dict) or not catalog.get('uri'):
        problems.append(f"{where}: Iceberg settings need catalog.uri, the REST catalog's URL.")
        catalog = catalog if isinstance(catalog, dict) else {}
    kind = str(catalog.get('type') or 'rest')
    if kind != 'rest':
        problems.append(
            f'{where}: Iceberg catalog type {kind}: services use REST catalogs (rest); a '
            'memory catalog lives in one process.'
        )
    for key, value in catalog.items():
        if ICEBERG_SECRETS.search(key) and _literal(value):
            problems.append(
                f"{where}: catalog.{key} is written in the file; use "
                f"\"{{{{ env_var('NAME') }}}}\" and set NAME in the service's environment."
            )
    table = str(config.get('table') or '')
    if len([p for p in table.split('.') if p]) < 2:
        problems.append(
            f'{where}: Iceberg settings need table with its namespace, such as analytics.events.'
        )
    from mage_ai.streaming.sinks.iceberg import (
        expire_settings,
        partition_field,
        rejoined,
    )

    partition_by = config.get('partition_by')
    if partition_by is not None:
        items = [partition_by] if isinstance(partition_by, str) else partition_by
        if not isinstance(items, list):
            problems.append(f'{where}: Iceberg partition_by is a list, such as [day(ts)].')
        else:
            for text in rejoined(items):
                try:
                    partition_field(text)
                except ValueError as error:
                    problems.append(f'{where}: {error}')
    try:
        expire_settings(config.get('expire_snapshots'))
    except ValueError as error:
        problems.append(f'{where}: {error}')
    settings = {k: v for k, v in config.items() if k in ICEBERG_SETTINGS}
    return dict(name=block.uuid, kind='iceberg', config=settings)


def _influxdb_connector(block, config: Dict, where: str, problems: List[str]) -> Dict:
    """MageML's InfluxDB sink, as line protocol; batch_size and timeout_ms are not used."""
    unknown = sorted(set(config) - INFLUXDB_SETTINGS)
    if unknown:
        problems.append(f'{where}: unknown InfluxDB settings {", ".join(unknown)}.')
    for key in ('url', 'token', 'org'):
        if not config.get(key):
            problems.append(f'{where}: InfluxDB settings need {key}.')
    if _literal(config.get('token')):
        problems.append(
            f"{where}: token is written in the file; use \"{{{{ env_var('NAME') }}}}\" and "
            "set NAME in the service's environment."
        )
    settings = {
        k: v for k, v in config.items()
        if k in INFLUXDB_SETTINGS and k not in ('batch_size', 'timeout_ms')
    }
    return dict(name=block.uuid, kind='influxdb', config=settings)


def _activemq_connector(block, role: str, config: Dict, where: str,
                        problems: List[str]) -> Dict:
    """MageML's ActiveMQ source and sink, over STOMP."""
    allowed = ACTIVEMQ_SOURCE_SETTINGS if role == 'source' else ACTIVEMQ_SETTINGS | {
        'receipt_timeout'}
    unknown = sorted(set(config) - allowed)
    if unknown:
        problems.append(f'{where}: unknown ActiveMQ settings {", ".join(unknown)}.')
    for key in ('connection_host', 'connection_port', 'queue_name'):
        if not config.get(key):
            problems.append(f'{where}: ActiveMQ settings need {key}.')
    if _literal(config.get('password')):
        problems.append(
            f"{where}: password is written in the file; use "
            f"\"{{{{ env_var('NAME') }}}}\" and set NAME in the service's environment."
        )
    settings = {k: v for k, v in config.items()
                if k in allowed and k not in ('batch_size', 'batch_timeout', 'configure_consume')}
    connector = dict(name=block.uuid, kind='activemq', config=settings)
    if role == 'source':
        if config.get('batch_size'):
            connector['batch_size'] = config['batch_size']
        if config.get('batch_timeout'):
            connector['timeout_ms'] = int(float(config['batch_timeout']) * 1000)
    return connector


def _pubsub_connector(block, role: str, config: Dict, where: str,
                      problems: List[str]) -> Dict:
    """MageML's Google Cloud Pub/Sub source and sink."""
    allowed = PUBSUB_SOURCE_SETTINGS if role == 'source' else PUBSUB_SETTINGS
    if config.get('path_to_credentials_json_file'):
        problems.append(
            f'{where}: path_to_credentials_json_file names a file on this machine; set '
            "GOOGLE_APPLICATION_CREDENTIALS (or use the platform's identity) in the "
            "service's environment instead."
        )
    unknown = sorted(set(config) - allowed - {'path_to_credentials_json_file'})
    if unknown:
        problems.append(f'{where}: unknown Pub/Sub settings {", ".join(unknown)}.')
    required = ('project_id', 'topic_id', 'subscription_id') if role == 'source' else (
        'project_id', 'topic_id')
    for key in required:
        if not config.get(key):
            problems.append(f'{where}: Pub/Sub settings need {key}.')
    # timeout is MageML's wait of a streaming pull; services pull without end.
    settings = {k: v for k, v in config.items()
                if k in allowed and k not in ('batch_size', 'timeout')}
    connector = dict(name=block.uuid, kind='pubsub', config=settings)
    if role == 'source' and config.get('batch_size'):
        connector['batch_size'] = config['batch_size']
    return connector


def _postgres_source_connector(block, config: Dict, where: str, problems: List[str]) -> Dict:
    """MageML's change capture source: the slot and the publication, and its batches."""
    unknown = sorted(set(config) - POSTGRES_SOURCE_SETTINGS)
    if unknown:
        problems.append(f'{where}: unknown PostgreSQL source settings {", ".join(unknown)}.')
    if config.get('snapshot') not in (None, 'initial', 'never'):
        problems.append(f'{where}: PostgreSQL snapshot is initial or never.')
    for key in ('host', 'database', 'user'):
        if not config.get(key):
            problems.append(f'{where}: PostgreSQL source settings need {key}.')
    if _literal(config.get('password')):
        problems.append(
            f"{where}: password is written in the file; use "
            f"\"{{{{ env_var('NAME') }}}}\" and set NAME in the service's environment."
        )
    start = config.get('start_lsn')
    if _literal(start) and start and not re.fullmatch(r'[0-9A-Fa-f]+/[0-9A-Fa-f]+', str(start)):
        problems.append(f'{where}: start_lsn {start} is not a log position such as 0/16B3748.')
    settings = {k: v for k, v in config.items()
                if k in POSTGRES_SOURCE_SETTINGS and k not in ('batch_size', 'batch_timeout')}
    connector = dict(name=block.uuid, kind='postgres', config=settings)
    if config.get('batch_size'):
        connector['batch_size'] = config['batch_size']
    if config.get('batch_timeout'):
        connector['timeout_ms'] = int(float(config['batch_timeout']) * 1000)
    return connector


def _mysql_source_connector(block, config: Dict, where: str, problems: List[str]) -> Dict:
    """MySQL change capture (ADR-0048): the server, the tables, and its batches."""
    unknown = sorted(set(config) - MYSQL_SOURCE_SETTINGS)
    if unknown:
        problems.append(f'{where}: unknown MySQL source settings {", ".join(unknown)}.')
    if config.get('snapshot') not in (None, 'initial', 'never'):
        problems.append(f'{where}: MySQL snapshot is initial or never.')
    for key in ('host', 'database'):
        if not config.get(key):
            problems.append(f'{where}: MySQL source settings need {key}.')
    if not (config.get('user') or config.get('username')):
        problems.append(f'{where}: MySQL source settings need user.')
    if _literal(config.get('password')):
        problems.append(
            f"{where}: password is written in the file; use "
            f"\"{{{{ env_var('NAME') }}}}\" and set NAME in the service's environment."
        )
    server_id = config.get('server_id')
    if _literal(server_id) and server_id is not None and not (
        str(server_id).isdigit() and 0 < int(server_id) < 2 ** 32
    ):
        problems.append(f'{where}: server_id is a replica id from 1 to 4294967295.')
    settings = {k: v for k, v in config.items()
                if k in MYSQL_SOURCE_SETTINGS and k not in ('batch_size', 'batch_timeout')}
    connector = dict(name=block.uuid, kind='mysql', config=settings)
    if config.get('batch_size'):
        connector['batch_size'] = config['batch_size']
    if config.get('batch_timeout'):
        connector['timeout_ms'] = int(float(config['batch_timeout']) * 1000)
    return connector


def _clickhouse_sink_settings(config: Dict, capture_: Capture, where: str,
                              problems: List[str]) -> Dict:
    """
    MageML's ClickHouse sink names an io_config.yaml profile and export settings
    (`config: {table_name: ...}`): the profile's connection, with its variables kept as
    references, and the table become the engine's sink settings. `mirror` keeps a change
    capture source's tables (ADR-0049). A sink the Ingestion page makes names its connection
    instead (host, port, username, password, database, secure): the engine reads it.
    """
    direct = {'host', 'port', 'username', 'password', 'database', 'secure'}
    if config.get('host'):
        unknown = sorted(set(config) - direct - {'config', 'mirror'})
        if unknown:
            problems.append(f'{where}: unknown ClickHouse sink settings {", ".join(unknown)}.')
        if _literal(config.get('password')):
            problems.append(
                f"{where}: password is written in the file; use "
                f"\"{{{{ env_var('NAME') }}}}\" and set NAME in the service's environment."
            )
        export_config = config.get('config') or {}
        if not export_config.get('table_name'):
            problems.append(f'{where}: the ClickHouse sink needs config.table_name.')
        settings = {k: config[k] for k in direct if config.get(k) is not None}
        settings['table'] = export_config.get('table_name')
        _clickhouse_mirror(config, settings, where, problems)
        return {k: v for k, v in settings.items() if v is not None}
    unknown = sorted(set(config) - {'profile', 'config', 'mirror'})
    if unknown:
        problems.append(f'{where}: unknown ClickHouse sink settings {", ".join(unknown)}.')
    export_config = config.get('config') or {}
    extra = sorted(set(export_config) - CLICKHOUSE_EXPORT_SETTINGS)
    if extra:
        problems.append(
            f'{where}: services do not take these ClickHouse export settings: '
            f'{", ".join(extra)}.'
        )
    if not export_config.get('table_name'):
        problems.append(f'{where}: the ClickHouse sink needs config.table_name.')
    profile = config.get('profile') or 'default'
    path = capture_.project / 'io_config.yaml'
    try:
        connection = compile_io_config(path.read_text(), profile) if path.is_file() else None
    except ValueError as error:
        problems.append(f'{where}: {error}')
        connection = None
    if connection is None:
        problems.append(f'{where}: io_config.yaml has no profile {profile}.')
        connection = {}
    interface = str(connection.get('CLICKHOUSE_INTERFACE') or 'http').lower()
    if interface not in ('http', 'https'):
        problems.append(f'{where}: CLICKHOUSE_INTERFACE {interface}: services use HTTP.')
    settings = {
        'host': connection.get('CLICKHOUSE_HOST'),
        'port': connection.get('CLICKHOUSE_PORT'),
        'username': connection.get('CLICKHOUSE_USERNAME'),
        'password': connection.get('CLICKHOUSE_PASSWORD'),
        'database': export_config.get('database') or connection.get('CLICKHOUSE_DATABASE'),
        'table': export_config.get('table_name'),
        'secure': interface == 'https',
        **{k: export_config[k] for k in ('auto_clean_name', 'case_sensitive',
                                          'allow_reserved_words') if k in export_config},
    }
    if not settings['host']:
        problems.append(f'{where}: profile {profile} has no CLICKHOUSE_HOST.')
    _clickhouse_mirror(config, settings, where, problems)
    return {k: v for k, v in settings.items() if v is not None}


def _clickhouse_mirror(config: Dict, settings: Dict, where: str, problems: List[str]) -> None:
    mirror = config.get('mirror')
    if mirror is None:
        return
    if not isinstance(mirror, dict) or not mirror.get('key'):
        problems.append(f'{where}: mirror is {{key: [id], deletes: delete}}.')
    elif (mirror.get('deletes') or 'delete') != 'delete':
        problems.append(
            f'{where}: a ClickHouse mirror takes deletes: delete; ClickHouse replaces '
            'whole rows, and a soft delete would lose the columns a delete does not carry.'
        )
    settings['mirror'] = mirror


def _feast_sink_settings(config: Dict, where: str, problems: List[str]) -> Dict:
    unknown = sorted(set(config) - FEAST_SINK_SETTINGS)
    if unknown:
        problems.append(f'{where}: unknown Feast sink settings {", ".join(unknown)}.')
    if not config.get('push_source_name'):
        problems.append(f"{where}: a Feast sink needs push_source_name, the push source of "
                        'the feature view it writes.')
    if config.get('to', 'online') not in ('online', 'offline', 'online_and_offline'):
        problems.append(f'{where}: to is online, offline or online_and_offline.')
    # url, headers and the other settings are checked as for an HTTP sink.
    checked = _http_sink_settings(
        {k: v for k, v in config.items() if k in HTTP_SINK_SETTINGS}, where, problems,
    )
    return {**checked, **{k: config[k] for k in ('push_source_name', 'to') if k in config}}


def _stream_connector(block, kinds: Dict[str, str], role: str, pipeline, capture_: Capture,
                      problems: List[str]) -> Optional[Dict]:
    connector = _stream_connector_settings(block, kinds, role, pipeline, capture_, problems)
    if connector is not None and role == 'sink' and _marked_dead_letter(block, pipeline):
        connector['dead_letter'] = True
    return connector


EVENT_HUBS_SETTINGS = {'connection_str', 'eventhub_name', 'consumer_group', 'batch_size',
                       'timeout_ms'}


def _event_hubs_connector(block, config: Dict, where: str, problems: List[str]) -> Dict:
    """
    Mage's Azure Event Hubs source, read through the namespace's Kafka endpoint (Standard
    tier and above): the event hub is the topic, the connection string the password. Blocks
    get {'data': <body text>}, as Mage's source hands them over.
    """
    unknown = sorted(set(config) - EVENT_HUBS_SETTINGS)
    if unknown:
        problems.append(f'{where}: unknown Azure Event Hubs settings {", ".join(unknown)}.')
    connection = config.get('connection_str')
    if not connection:
        problems.append(f'{where}: Azure Event Hubs needs connection_str.')
    elif _literal(connection):
        problems.append(
            f"{where}: connection_str is written in the file; use "
            f"\"{{{{ env_var('NAME') }}}}\" and set NAME in the service's environment."
        )
    if not config.get('eventhub_name'):
        problems.append(f'{where}: Azure Event Hubs needs eventhub_name.')
    settings = dict(
        event_hubs_connection_string=connection,
        topic=config.get('eventhub_name'),
        consumer_group=config.get('consumer_group') or '$Default',
        # Mage's source starts at the beginning of each partition.
        auto_offset_reset='earliest',
    )
    return dict(name=block.uuid, kind='kafka', config=settings,
                batch_size=config.get('batch_size') or 100,
                timeout_ms=config.get('timeout_ms'))


def _delivery(prefix: str, source: Dict, sinks: List[Dict], dead_letter: Optional[Dict],
              capture_: Capture, problems: List[str]) -> Optional[str]:
    """
    The stream's delivery from its Kafka source's `delivery` setting: exactly_once commits
    the source's positions with the sinks' writes in one transaction, a Kafka one (I-36) when
    every sink, dead letters included, is Kafka, or a PostgreSQL one when every one is
    PostgreSQL (EXACTLY_ONCE_POSTGRES.md). The engine's manifest check says the same
    (Stream::exactly_once_target).
    """
    delivery = (source.get('config') or {}).pop('delivery', None)
    if delivery in (None, '', 'at_least_once'):
        return None
    if delivery != 'exactly_once':
        problems.append(
            f'{prefix}: delivery is at_least_once or exactly_once, not {delivery!r}.'
        )
        return None
    if source.get('kind') != 'kafka':
        problems.append(
            f'{prefix}: delivery: exactly_once needs a Kafka source; {source["name"]} is not '
            'Kafka.'
        )
        return None
    outputs = [*sinks, *([dead_letter] if dead_letter else [])]
    kinds = {c.get('kind') for c in outputs}
    if kinds == {'kafka'}:
        capture_.notes.append(
            f'{prefix} writes exactly once: the sinks\' messages and the source\'s offsets '
            'commit in one Kafka transaction, about once a second, so consumers that read with '
            'isolation.level=read_committed see each output once, through crashes and '
            'rebalances. The sinks must be on the source\'s cluster.'
        )
        return 'exactly_once'
    if kinds == {'postgres'}:
        capture_.notes.append(
            f'{prefix} writes exactly once: the sinks\' rows and the source\'s next offsets '
            'commit in one PostgreSQL transaction, about once a second, and each partition '
            'starts where mageml_stream_positions (in the first sink\'s schema) says, through '
            'crashes and rebalances. The sinks must write to one database as one user.'
        )
        return 'exactly_once'
    if kinds == {'iceberg'}:
        if len(outputs) > 1:
            problems.append(
                f'{prefix}: delivery: exactly_once into Iceberg commits one table with the '
                'source\'s positions, so the stream has one Iceberg sink and no dead letters.'
            )
            return None
        capture_.notes.append(
            f'{prefix} writes exactly once: each Iceberg commit appends the batches\' data '
            'files and sets the source\'s next offsets as table properties, and each '
            'partition starts where the table says, through crashes and rebalances.'
        )
        return 'exactly_once'
    listed = ', '.join(f'{c["name"]} ({c.get("kind")})' for c in outputs)
    problems.append(
        f'{prefix}: delivery: exactly_once needs every sink, dead letters included, to be '
        'Kafka (on the source\'s cluster), every one to be PostgreSQL (on one database), or '
        'one Iceberg sink: '
        f'the outputs commit in one transaction with the source\'s positions; this stream '
        f'writes to {listed}.'
    )
    return None


def _marked_dead_letter(block, pipeline) -> bool:
    """Whether a YAML sink sets `dead_letter: true`."""
    try:
        config = compile_stream_config(Path(block.file_path).read_text(),
                                       getattr(pipeline, 'variables', None))
    except (OSError, ValueError):
        return False
    return bool(config.get('dead_letter'))


def _stream_connector_settings(block, kinds: Dict[str, str], role: str, pipeline,
                               capture_: Capture, problems: List[str]) -> Optional[Dict]:
    where = f'Pipeline {pipeline.uuid}, {role} {block.uuid}'
    language = str(getattr(block.language, 'value', block.language))
    if language != 'yaml':
        problems.append(
            f'{where} is written in {language}; services run stream {role}s set up in YAML '
            f'({", ".join(sorted(kinds))}). Custom Python {role}s come later.'
        )
        return None
    path = Path(block.file_path).resolve()
    if not path.is_file():
        problems.append(f'{where}: its file {path} is missing.')
        return None
    capture_.stream_files.add(path)
    try:
        config = compile_stream_config(path.read_text(), getattr(pipeline, 'variables', None))
    except ValueError as error:
        problems.append(f'{where}: {error}')
        return None
    connector_type = config.pop('connector_type', None)
    # Read by _marked_dead_letter; not a connector setting.
    config.pop('dead_letter', None)
    # Read by _event_time; not a connector setting.
    config.pop('event_time', None)
    # Read by sample capture, which redacts them; not a connector setting.
    config.pop('secret_fields', None)
    if connector_type not in kinds:
        problems.append(
            f'{where} uses the {connector_type or "unnamed"} connector; services run '
            f'{", ".join(sorted(kinds))} {role}s now, and {STREAM_PLANNED}.'
        )
        return None
    kind = kinds[connector_type]
    if kind == 'stdout':
        return dict(name=block.uuid, kind=kind, config={})
    if kind == 'http' and role == 'source':
        if connector_type == 'amplitude':
            # Amplitude retries an event for hours and cannot send an Idempotency-Key: its
            # uuid identifies it. User payloads have none and are not deduplicated.
            config = dict(dict(idempotency_key_field='uuid'), **config)
        return dict(name=block.uuid, kind=kind,
                    config=_webhook_settings(config, where, problems))
    if kind == 'http':
        return dict(name=block.uuid, kind=kind,
                    config=_http_sink_settings(config, where, problems))
    if kind == 'feast':
        return dict(name=block.uuid, kind=kind,
                    config=_feast_sink_settings(config, where, problems))
    if kind == 'amplitude':
        return dict(name=block.uuid, kind=kind,
                    config=_amplitude_sink_settings(config, where, problems))
    if connector_type == 'azure_event_hub':
        return _event_hubs_connector(block, config, where, problems)
    if kind == 'rabbitmq':
        return _rabbitmq_connector(block, role, config, where, problems)
    if kind == 'nats':
        return _nats_connector(block, role, config, where, problems)
    if kind == 'mongodb':
        return _mongodb_connector(block, role, config, where, problems)
    if kind == 'ibm_mq':
        return _ibm_mq_connector(block, role, config, where, problems)
    if kind == 'object_storage':
        return _object_storage_connector(block, connector_type, config, where, problems)
    if kind == 'search':
        return _search_connector(block, connector_type, config, where, problems)
    if kind == 'influxdb':
        return _influxdb_connector(block, config, where, problems)
    if kind == 'iceberg':
        return _iceberg_connector(block, config, where, problems)
    if kind == 'activemq':
        return _activemq_connector(block, role, config, where, problems)
    if kind == 'pubsub':
        return _pubsub_connector(block, role, config, where, problems)
    if kind == 'sqs':
        return _sqs_connector(block, config, where, problems)
    if kind == 'postgres' and role == 'source':
        return _postgres_source_connector(block, config, where, problems)
    if kind == 'mysql':
        return _mysql_source_connector(block, config, where, problems)
    if kind == 'postgres':
        return dict(name=block.uuid, kind='postgres',
                    config=_postgres_sink_settings(config, where, problems))
    if kind == 'clickhouse':
        return dict(name=block.uuid, kind='clickhouse',
                    config=_clickhouse_sink_settings(config, capture_, where, problems))
    if role == 'source':
        if config.get('include_metadata') and str(
            (config.get('serde_config') or {}).get('serialization_method') or ''
        ).upper() == 'RAW_VALUE':
            problems.append(
                f'{where}: include_metadata with RAW_VALUE is not supported by services: the '
                'bytes cannot go in the JSON message its metadata wraps.'
            )
        serde = config.get('serde_config') or {}
        method = str(serde.get('serialization_method') or 'JSON').upper()
        if method == 'AVRO':
            # Decoded by the engine with the schemas of the registry, to JSON for the blocks.
            if not serde.get('schema_registry_url'):
                problems.append(f'{where}: AVRO messages need serde_config.schema_registry_url.')
            config['serde_config'] = {
                k: v for k, v in serde.items()
                if k in ('serialization_method', 'schema_registry_url',
                         'schema_registry_username', 'schema_registry_password') and v
            }
        elif method == 'RAW_VALUE':
            # The blocks get each message's bytes, as in Mage.
            config['serde_config'] = dict(serialization_method='RAW_VALUE')
        else:
            if method != 'JSON':
                problems.append(
                    f'{where}: {method} messages are not supported by services yet; services '
                    'read JSON messages, text, raw bytes (RAW_VALUE), and Avro with a schema '
                    'registry.'
                )
            config.pop('serde_config', None)
        offset = config.get('offset')
        if offset:
            # The listed partitions start there when the consumer group has nothing
            # committed for them; then the committed position wins.
            if not isinstance(offset, dict) or not offset.get('partitions'):
                problems.append(
                    f'{where}: offset needs partitions, a list of {{topic, partition}}, as in '
                    'MageML.'
                )
            elif str(offset.get('type') or 'beginning') not in (
                    'beginning', 'end', 'int', 'timestamp'):
                problems.append(
                    f'{where}: offset type {offset.get("type")} is not beginning, end, int or '
                    'timestamp.'
                )
        else:
            config.pop('offset', None)
        if not config.get('include_metadata'):
            config.pop('include_metadata', None)
        allowed = KAFKA_SOURCE_SETTINGS
    else:
        allowed = KAFKA_SINK_SETTINGS
    return dict(
        name=block.uuid, kind=kind, config=_kafka_settings(config, allowed, where, problems),
        batch_size=config.get('batch_size'), timeout_ms=config.get('timeout_ms'),
    )


def _stream_pipeline_entry(pipeline, project: Path, repo_config, capture_: Capture,
                           problems: List[str]) -> Optional[Dict]:
    """
    A streaming pipeline for the manifest: its YAML source and sinks become the stream's
    connectors, and its Python transformers run on each batch of messages.
    """
    prefix = f'Pipeline {pipeline.uuid}'
    sources, sinks, transformers = [], [], []
    for block in pipeline.blocks_by_uuid.values():
        block_type = str(getattr(block.type, 'value', block.type))
        if block_type in NOTEBOOK_TYPES:
            capture_.notes.append(
                f'{prefix}, block {block.uuid}: a {block_type} block; it is notebook only and '
                'left out.'
            )
        elif block_type == 'data_loader':
            sources.append(block)
        elif block_type == 'data_exporter':
            sinks.append(block)
        elif block_type == 'transformer':
            transformers.append(block)
        else:
            problems.append(
                f'{prefix}, block {block.uuid} is a {block_type} block; a stream has a source, '
                'transformers and sinks.'
            )
    if len(sources) != 1:
        problems.append(f'{prefix} is a stream with {len(sources)} sources; it needs one.')
        return None
    if not sinks:
        problems.append(f'{prefix} is a stream with no sink.')
        return None
    source_block = sources[0]
    source = _stream_connector(source_block, STREAM_SOURCES, 'source', pipeline, capture_,
                               problems)
    blocks = []
    for block in transformers:
        language = str(getattr(block.language, 'value', block.language))
        if language == 'yaml':
            if _is_lookup(pipeline, block):
                entry = _lookup_entry(pipeline, block, project, prefix, capture_, problems)
            elif _is_pattern(pipeline, block):
                entry = _pattern_entry(pipeline, block, project, prefix, capture_, problems)
            else:
                entry = _window_entry(pipeline, block, project, prefix, capture_, problems)
            if entry is not None:
                entry['upstream'] = [u for u in entry['upstream'] if u != source_block.uuid]
                blocks.append(entry)
            continue
        if language == 'sql':
            entry = _stream_sql_entry(pipeline, block, project, prefix, capture_, problems)
            if entry is not None:
                entry['upstream'] = [u for u in entry['upstream'] if u != source_block.uuid]
                blocks.append(entry)
            continue
        if language not in ('python', 'rust', 'r'):
            problems.append(
                f'{prefix}, block {block.uuid} is written in {language}; services run stream '
                'transformers written in Python, Rust, R or SQL.'
            )
            continue
        entry = _block_entry(pipeline, block, project, repo_config, capture_, problems, {},
                             stream=True)
        if entry is None:
            continue
        if entry.pop('conditions', None):
            problems.append(
                f'{prefix}, block {block.uuid} has conditions, which stream transformers do not '
                'run.'
            )
        # The source is not a block of the stream: transformers after it are its roots.
        entry['upstream'] = [u for u in entry['upstream'] if u != source_block.uuid]
        blocks.append(entry)
    sink_entries = []
    dead_letters = []
    dead_letter_lookups = [b['uuid'] for b in blocks if b.get('language') == 'lookup'
                           and (b.get('lookup') or {}).get('missing') == 'dead_letter']
    for block in sinks:
        sink = _stream_connector(block, STREAM_SINKS, 'sink', pipeline, capture_, problems)
        if sink is None:
            continue
        if sink.pop('dead_letter', False):
            # Messages that fail go there, whichever block it hangs from.
            for key in ('batch_size', 'timeout_ms', 'buffer_bytes', 'buffer_ms'):
                sink.pop(key, None)
            dead_letters.append(sink)
            continue
        upstream = list(block.upstream_block_uuids or [])
        if len(upstream) != 1:
            problems.append(f'{prefix}, sink {block.uuid} needs one upstream block.')
            continue
        if upstream[0] == source_block.uuid:
            if blocks:
                problems.append(
                    f'{prefix}, sink {block.uuid} writes the source\'s messages next to '
                    'transformers; services do not run that yet. Put a transformer that '
                    'returns its messages before it.'
                )
                continue
        else:
            sink['after'] = upstream[0]
        sink.pop('batch_size', None)
        sink.pop('timeout_ms', None)
        sink_entries.append(sink)
    if dead_letter_lookups and not dead_letters:
        problems.append(
            f'{prefix}: lookup {", ".join(dead_letter_lookups)} sends messages without a row '
            'to dead letters (missing: dead_letter), and the stream has no dead-letter sink: '
            'add one (dead_letter: true on a sink), or set missing to keep or drop.'
        )
    if source is None:
        return None
    batch = dict(
        max_records=int(source.pop('batch_size', None) or 100),
        max_wait_ms=int(source.pop('timeout_ms', None) or 500),
    )
    _apply_object_buffers(prefix, source, sink_entries, batch, capture_)
    retry = getattr(pipeline, 'retry_config', None) or {}
    errors = dict(
        retries=int(retry.get('retries', 3)),
        delay_seconds=float(retry.get('delay', 1)),
        max_delay_seconds=float(retry.get('max_delay', 30)),
    )
    capture_.notes.append(
        f'{prefix} runs from the service\'s start, with no trigger. A batch that still fails '
        f'after {errors["retries"]} retries stops the stream, so no message is dropped; its '
        'position stays where it was. A sink with dead_letter: true takes the messages that '
        'fail on their own instead.'
    )
    if len(dead_letters) > 1:
        problems.append(
            f'{prefix} has {len(dead_letters)} dead-letter sinks '
            f'({", ".join(d["name"] for d in dead_letters)}); a stream has one.'
        )
    elif dead_letters:
        errors['dead_letter'] = dead_letters[0]
    if not sink_entries and not problems:
        problems.append(f'{prefix} has only a dead-letter sink; it needs a sink for its messages.')
    stream = dict(source=source, sinks=sink_entries, batch=batch, errors=errors)
    delivery = _delivery(prefix, source, sink_entries, errors.get('dead_letter'),
                         capture_, problems)
    if delivery:
        stream['delivery'] = delivery
    time = _event_time(source_block, pipeline, prefix, bool(dead_letters), problems)
    if time is not None:
        stream['time'] = time
    for entry in blocks:
        # A MATCH_RECOGNIZE block's ORDER BY: the engine matches in event-time order.
        order_by = entry.pop('order_by', None)
        field = (time or {}).get('field')
        if order_by is None:
            continue
        if field is None:
            capture_.notes.append(
                f'{prefix}, block {entry["uuid"]}: ORDER BY {order_by}; the stream\'s event '
                'time is the source\'s timestamp, so matches follow that. Set event_time '
                f'field: {order_by} on the source to order by the field.'
            )
        elif order_by != field:
            problems.append(
                f'{prefix}, block {entry["uuid"]} orders by {order_by}, and the stream\'s '
                f'event time is {field}: a pattern matches in event-time order, so ORDER BY '
                f'{field}.'
            )
    return dict(
        uuid=pipeline.uuid,
        name=pipeline.name or pipeline.uuid,
        description=pipeline.description or None,
        max_concurrent_runs=1,
        variables=_json_safe(getattr(pipeline, 'variables', None) or {}),
        blocks=blocks,
        triggers=[],
        stream=stream,
    )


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
        config = compile_stream_config(Path(source_block.file_path).read_text(),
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
            max_delay_seconds=float(retry.max_delay or 0),
            exponential_backoff=bool(retry.exponential_backoff),
        ),
        configuration=_json_safe(block.configuration or {}),
    )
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


WINDOW_TYPES = ('tumbling', 'hopping', 'session')
WINDOW_FUNCTIONS = ('sum', 'min', 'max', 'avg', 'distinct')


def _batch_blocks(manifest: Dict):
    """The blocks of the manifest's pipelines that are not streams."""
    for pipeline in manifest.get('pipelines') or []:
        if not pipeline.get('stream'):
            yield from pipeline['blocks']


STREAM_SQL_REFERENCE = re.compile(r'\{\{(.*?)\}\}', re.S)


def _stream_sql_entry(pipeline, block, project: Path, prefix: str, capture_: Capture,
                      problems: List[str]) -> Optional[Dict]:
    """
    A stream's SQL transformer, which the engine runs on each batch with Polars SQL: the
    batch is the table `messages` (Mage's `{{ df_1 }}` too), the stream's broadcast values
    the table `broadcast` (stream_sql.rs).
    """
    where = f'{prefix}, block {block.uuid}'
    path = Path(block.file_path).resolve()
    try:
        text = path.read_text()
    except OSError as error:
        problems.append(f'{where}: {error}')
        return None
    others = sorted({
        reference.strip() for reference in STREAM_SQL_REFERENCE.findall(text)
        if reference.strip() != 'df_1'
    })
    if others:
        problems.append(
            f'{where} uses {", ".join("{{ " + o + " }}" for o in others)}; a stream\'s SQL '
            'block reads the table messages (also {{ df_1 }}) and broadcast.'
        )
        return None
    from mage_ai.streaming import sql as stream_sql

    try:
        stream_sql.query_of(text)
        window = stream_sql.window_of(text)
        pattern = stream_sql.pattern_of(text)
        temporal = stream_sql.temporal_of(text) if window is None and pattern is None else None
    except stream_sql.StreamSqlError as error:
        problems.append(f'{where}: {error}.')
        return None
    if len(block.upstream_block_uuids or []) > 1:
        problems.append(f'{where} reads {len(block.upstream_block_uuids)} blocks; a stream '
                        'block reads one.')
        return None
    if window is not None:
        # Grouped by a window: the engine's window block, which keeps its windows.
        spec = _window_spec(window, where, problems)
        if spec is None:
            return None
        capture_.files.add(path)
        return dict(
            uuid=block.uuid,
            type='transformer',
            language='window',
            file=str(path.relative_to(project)),
            sha256=_digest(path),
            upstream=list(block.upstream_block_uuids or []),
            window=spec,
        )
    if pattern is not None:
        # MATCH_RECOGNIZE: the engine's pattern block. The column it orders by is checked
        # against the stream's event time once that is read (_stream_entry).
        spec = _pattern_spec(pattern['pattern'], where, problems)
        if spec is None:
            return None
        capture_.files.add(path)
        return dict(
            uuid=block.uuid,
            type='transformer',
            language='pattern',
            file=str(path.relative_to(project)),
            sha256=_digest(path),
            upstream=list(block.upstream_block_uuids or []),
            pattern=spec,
            order_by=pattern['order_by'],
        )
    try:
        columns = stream_sql.columns_of(block.configuration)
    except stream_sql.StreamSqlError as error:
        problems.append(f'{where}: {error}.')
        return None
    capture_.files.add(path)
    capture_.has_stream_sql = True
    entry = dict(
        uuid=block.uuid,
        type='transformer',
        language='sql',
        file=str(path.relative_to(project)),
        sha256=_digest(path),
        upstream=list(block.upstream_block_uuids or []),
    )
    if columns:
        # The engine reads the declared columns from the block's configuration.
        entry['configuration'] = dict(columns=_json_safe(block.configuration['columns']))
    if temporal is not None:
        # Temporal joins: the engine runs the compiled query, each joined table made per batch
        # by a history lookup through the block's io_config.yaml profile.
        connection = _join_connection(block, capture_, where, problems)
        if connection is None:
            return None
        entry['joins'] = dict(query=temporal['query'], tables=[
            dict(name=join['name'], lookup=dict(
                connection=connection,
                history=join['history'],
                key=join['key'],
                match=join['match'],
                **({'as_of': join['as_of']} if join['as_of'] else {}),
            ))
            for join in temporal['joins']
        ])
    return entry


# io_config.yaml's PostgreSQL settings as a lookup's connection.
JOIN_CONNECTION = dict(
    host='POSTGRES_HOST', port='POSTGRES_PORT', database='POSTGRES_DBNAME',
    username='POSTGRES_USER', password='POSTGRES_PASSWORD', schema='POSTGRES_SCHEMA',
    sslmode='POSTGRES_SSLMODE', sslrootcert='POSTGRES_SSLROOTCERT',
    connect_timeout='POSTGRES_CONNECT_TIMEOUT',
)


def _join_connection(block, capture_: Capture, where: str,
                     problems: List[str]) -> Optional[Dict]:
    """
    The PostgreSQL connection a SQL block's temporal joins read their histories through:
    the block's io_config.yaml profile (data_provider_profile, default `default`), its
    env_var() references kept for the service to fill in.
    """
    configuration = block.configuration or {}
    provider = configuration.get('data_provider')
    if provider not in (None, '', 'postgres'):
        problems.append(f'{where}: a temporal join reads a PostgreSQL history; the block\'s '
                        f'data provider is {provider}.')
        return None
    profile = configuration.get('data_provider_profile') or 'default'
    path = capture_.project / 'io_config.yaml'
    try:
        settings = compile_io_config(path.read_text(), profile) if path.is_file() else None
    except ValueError as error:
        problems.append(f'{where}: {error}')
        return None
    if settings is None:
        problems.append(f'{where}: a temporal join reads its history through the block\'s '
                        f'io_config.yaml profile, and there is no profile {profile}.')
        return None
    found = len(problems)
    method = str(settings.get('POSTGRES_CONNECTION_METHOD') or 'direct').lower()
    if method != 'direct':
        problems.append(f'{where}: profile {profile} connects by {method}; services connect '
                        'to PostgreSQL directly.')
    for key in ('POSTGRES_HOST', 'POSTGRES_DBNAME', 'POSTGRES_USER'):
        if not settings.get(key):
            problems.append(f'{where}: profile {profile} has no {key}, which a temporal '
                            'join needs.')
    if _literal(settings.get('POSTGRES_PASSWORD')):
        problems.append(
            f"{where}: profile {profile} writes POSTGRES_PASSWORD in io_config.yaml; use "
            f"\"{{{{ env_var('NAME') }}}}\" and set NAME in the service's environment."
        )
    if len(problems) > found:
        return None
    return {name: settings[key] for name, key in JOIN_CONNECTION.items()
            if settings.get(key) not in (None, '')}


def _is_lookup(pipeline, block) -> bool:
    try:
        config = compile_stream_config(Path(block.file_path).read_text(),
                                       getattr(pipeline, 'variables', None))
    except (OSError, ValueError):
        return False
    return isinstance(config, dict) and 'lookup' in config


LOOKUP_SETTINGS = {
    'connection', 'query', 'key', 'match', 'into', 'cache_seconds', 'cache_rows', 'missing',
    'history', 'as_of', 'max_wait_seconds',
}
LOOKUP_CONNECTION_SETTINGS = {
    'host', 'port', 'database', 'username', 'user', 'password', 'sslmode', 'sslrootcert',
    'connect_timeout', 'schema',
}
LOOKUP_MISSING = ('keep', 'drop', 'dead_letter')


def _lookup_entry(pipeline, block, project: Path, prefix: str, capture_: Capture,
                  problems: List[str]) -> Optional[Dict]:
    """
    A YAML transformer with `lookup:`, which the engine runs (service/src/stream_lookup.rs):
    each message gets the row of a PostgreSQL query that matches its key, asked once per
    batch for the keys its cache does not hold.

        lookup:
          connection:
            host: "{{ env_var('PG_HOST') }}"
            database: shop
            username: reader
            password: "{{ env_var('PG_PASSWORD') }}"
          query: SELECT id, name, category FROM products WHERE id::text = ANY($1)
          key: product_id
          match: id
          into: product            # optional: without it the row's columns merge
          cache_seconds: 300
          missing: keep            # keep, drop or dead_letter

    A temporal join reads a history table (a PostgreSQL sink's `history` mode) instead of a
    query: `history: products_history` and `as_of: ordered_at` give each message the version
    valid at its time, after waiting up to `max_wait_seconds` for the history to reach it.
    """
    where = f'{prefix}, block {block.uuid}'
    path = Path(block.file_path).resolve()
    try:
        config = compile_stream_config(path.read_text(), getattr(pipeline, 'variables', None))
    except (OSError, ValueError) as error:
        problems.append(f'{where}: {error}')
        return None
    lookup = config.get('lookup')
    if not isinstance(lookup, dict):
        problems.append(f'{where}: lookup is a mapping of its connection, query and key.')
        return None
    found = len(problems)
    unknown = sorted(set(lookup) - LOOKUP_SETTINGS)
    if unknown:
        problems.append(f'{where}: unknown lookup settings {", ".join(unknown)}.')
    connection = lookup.get('connection')
    if not isinstance(connection, dict):
        problems.append(f'{where}: lookup needs connection, the PostgreSQL host, database, '
                        'username and password.')
        connection = {}
    unknown = sorted(set(connection) - LOOKUP_CONNECTION_SETTINGS)
    if unknown:
        problems.append(f'{where}: unknown lookup connection settings {", ".join(unknown)}.')
    for key in ('host', 'database'):
        if not connection.get(key):
            problems.append(f'{where}: the lookup connection needs {key}.')
    if not (connection.get('username') or connection.get('user')):
        problems.append(f'{where}: the lookup connection needs username.')
    if _literal(connection.get('password')):
        problems.append(
            f"{where}: password is written in the file; use "
            f"\"{{{{ env_var('NAME') }}}}\" and set NAME in the service's environment."
        )
    query = lookup.get('query')
    history = lookup.get('history')
    if history is not None:
        if not isinstance(history, str) or not history:
            problems.append(f'{where}: lookup history is a history table, such as '
                            'products_history.')
        if query:
            problems.append(f'{where}: lookup reads a query or a history table, not both.')
    elif not isinstance(query, str) or '$1' not in query:
        problems.append(f'{where}: the lookup query reads the keys as $1, a text array, such as '
                        'SELECT id, name FROM products WHERE id::text = ANY($1).')
    as_of = lookup.get('as_of')
    if as_of is not None:
        if not isinstance(as_of, str) or not as_of:
            problems.append(f'{where}: lookup as_of is the message field with its time.')
        if history is None:
            problems.append(f'{where}: lookup as_of reads a history table: set history.')
    wait = lookup.get('max_wait_seconds', 30)
    if isinstance(wait, bool) or not isinstance(wait, (int, float)) or wait < 0:
        problems.append(f'{where}: lookup max_wait_seconds is a number of seconds, 0 or more.')
    for key in ('key', 'match'):
        if not isinstance(lookup.get(key), str) or not lookup.get(key):
            problems.append(f'{where}: lookup needs {key}: the '
                            + ('message field whose value is looked up.' if key == 'key'
                               else 'column of the query\'s rows that holds the key.'))
    if lookup.get('into') is not None and not isinstance(lookup.get('into'), str):
        problems.append(f'{where}: lookup into is the field the row goes into.')
    seconds = lookup.get('cache_seconds', 300)
    if isinstance(seconds, bool) or not isinstance(seconds, (int, float)) or seconds < 0:
        problems.append(f'{where}: lookup cache_seconds is a number of seconds, 0 or more.')
    rows = lookup.get('cache_rows', 100000)
    if isinstance(rows, bool) or not isinstance(rows, int) or rows < 1:
        problems.append(f'{where}: lookup cache_rows is a number of keys, 1 or more.')
    missing = lookup.get('missing', 'keep')
    if missing not in LOOKUP_MISSING:
        problems.append(f'{where}: lookup missing is one of {", ".join(LOOKUP_MISSING)}.')
    if len(problems) > found:
        return None
    capture_.files.add(path)
    return dict(
        uuid=block.uuid,
        type='transformer',
        language='lookup',
        file=str(path.relative_to(project)),
        sha256=_digest(path),
        upstream=list(block.upstream_block_uuids or []),
        lookup={k: v for k, v in lookup.items() if k in LOOKUP_SETTINGS},
    )


def _window_entry(pipeline, block, project: Path, prefix: str, capture_: Capture,
                  problems: List[str]) -> Optional[Dict]:
    """
    A YAML transformer with `window:`, which the engine computes over event time:

        window:
          key: card_id                  # optional: windows per value of this field
          type: tumbling                # tumbling, hopping or session
          size_seconds: 60              # tumbling and hopping
          slide_seconds: 10             # hopping: a new window every slide
          gap_seconds: 300              # session: a key's events closer than this
          aggregate:
            payments: count
            total: {sum: amount}
            largest: {max: amount}
            mean: {avg: amount}
            shops: {distinct: shop_id}
    """
    where = f'{prefix}, block {block.uuid}'
    path = Path(block.file_path).resolve()
    try:
        config = compile_stream_config(path.read_text(), getattr(pipeline, 'variables', None))
    except (OSError, ValueError) as error:
        problems.append(f'{where}: {error}')
        return None
    window = config.get('window')
    if not isinstance(window, dict):
        problems.append(f'{where} is a YAML transformer without window:; YAML transformers in '
                        'a stream are windows, lookups or patterns, and the others are written '
                        'in Python, Rust or R.')
        return None
    spec = _window_spec(window, where, problems)
    if spec is None:
        return None
    capture_.files.add(path)
    return dict(
        uuid=block.uuid,
        type='transformer',
        language='window',
        file=str(path.relative_to(project)),
        sha256=_digest(path),
        upstream=list(block.upstream_block_uuids or []),
        window=spec,
    )


def _window_spec(window: Dict, where: str, problems: List[str]) -> Optional[Dict]:
    """The engine's window spec of a YAML window: or of a SQL query grouped by a window
    (streaming/sql.py window_of); None with the problems said."""
    kind = window.get('type', 'tumbling')
    if kind not in WINDOW_TYPES:
        problems.append(f'{where}: window type is one of {", ".join(WINDOW_TYPES)}.')
        return None

    def millis(name: str) -> Optional[int]:
        value = window.get(name)
        if isinstance(value, bool) or not isinstance(value, (int, float)) or value <= 0:
            problems.append(f'{where}: window {name} is a number of seconds above 0.')
            return None
        return int(value * 1000)

    if kind == 'tumbling':
        spec_kind = dict(type=kind, size_ms=millis('size_seconds'))
    elif kind == 'hopping':
        spec_kind = dict(type=kind, size_ms=millis('size_seconds'),
                         slide_ms=millis('slide_seconds'))
        if (None not in spec_kind.values()
                and spec_kind['size_ms'] % spec_kind['slide_ms'] != 0):
            problems.append(f'{where}: a hopping window\'s size is a whole number of slides.')
    else:
        spec_kind = dict(type=kind, gap_ms=millis('gap_seconds'))
    key_as = window.get('key_as')
    if key_as is not None and (not isinstance(key_as, str) or not key_as
                               or key_as in ('window_start', 'window_end')):
        problems.append(f'{where}: key_as names the result\'s field for the key, other than '
                        'window_start and window_end.')
        return None
    aggregates = []
    for name, function in (window.get('aggregate') or {}).items():
        if name in (key_as or 'key', 'window_start', 'window_end'):
            problems.append(f'{where}: {name} is a field of every window result; name the '
                            'aggregate otherwise.')
        elif function == 'count':
            aggregates.append([str(name), 'count'])
        elif (isinstance(function, dict) and len(function) == 1
              and next(iter(function)) in WINDOW_FUNCTIONS
              and isinstance(next(iter(function.values())), str)):
            ((fn, field),) = function.items()
            aggregates.append([str(name), {fn: field}])
        else:
            problems.append(f'{where}: aggregate {name} is count, or one of '
                            f'{", ".join(WINDOW_FUNCTIONS)} of a field, such as '
                            '{sum: amount}.')
    if not aggregates:
        problems.append(f'{where}: a window needs aggregate, such as {{payments: count}}.')
    if None in spec_kind.values() or not aggregates:
        return None
    spec = dict(key=window.get('key'), kind=spec_kind, aggregates=aggregates)
    if key_as:
        spec['key_as'] = key_as
    return spec


def _is_pattern(pipeline, block) -> bool:
    try:
        config = compile_stream_config(Path(block.file_path).read_text(),
                                       getattr(pipeline, 'variables', None))
    except (OSError, ValueError):
        return False
    return isinstance(config, dict) and 'pattern' in config


PATTERN_SETTINGS = {'key', 'key_as', 'within_seconds', 'steps', 'without', 'measures'}
PATTERN_MEASURES = ('first', 'last', 'sum', 'min', 'max', 'avg', 'count')
PATTERN_STEP_SETTINGS = {'name', 'where', 'times', 'more', 'at_most', 'absent', 'without'}
PATTERN_OPS = ('eq', 'ne', 'lt', 'le', 'gt', 'ge', 'in', 'exists')
PATTERN_FIELDS = ('pattern_start', 'pattern_end')


def _pattern_entry(pipeline, block, project: Path, prefix: str, capture_: Capture,
                   problems: List[str]) -> Optional[Dict]:
    """
    A YAML transformer with `pattern:`, which the engine matches over event time
    (mage_stream_core::pattern): per key, steps that happen in order within a limit.

        pattern:
          key: card_id                  # optional: matches per value of this field
          within_seconds: 600           # from the first step's event to the last step
          steps:
            - name: small
              where: {amount: {lt: 1}}
            - name: large
              where: {amount: {gt: 500}, currency: EUR}
          without: {type: card_reset}   # optional: drops the key's matches in progress
          measures:                     # optional: the result's fields in place of the
            small_amount: {first: small.amount}   # steps' events
            large_amount: {last: large.amount}
            matched_at: pattern_end

    A step's `where` tests fields (`a.b` for a nested one): a value is equality, a mapping
    takes eq, ne, lt, le, gt, ge, in (a list) or exists (true or false). `times: 3` takes
    three events, and with `more: true` three or more (every further event that meets it,
    until the next step's); `times: 0` makes a step optional: at most one event, or any
    number with `more`; `at_most: 5` bounds a step's events; `absent: true` on the last
    step is met when no event meets it within the limit. A measure is pattern_start,
    pattern_end, or first, last, sum, min, max, avg or count of `step.field` (count of
    `step` counts its events). A SQL block's MATCH_RECOGNIZE query compiles to these
    settings (streaming/sql.py pattern_of).
    """
    where = f'{prefix}, block {block.uuid}'
    path = Path(block.file_path).resolve()
    try:
        config = compile_stream_config(path.read_text(), getattr(pipeline, 'variables', None))
    except (OSError, ValueError) as error:
        problems.append(f'{where}: {error}')
        return None
    spec = _pattern_spec(config.get('pattern'), where, problems)
    if spec is None:
        return None
    capture_.files.add(path)
    return dict(
        uuid=block.uuid,
        type='transformer',
        language='pattern',
        file=str(path.relative_to(project)),
        sha256=_digest(path),
        upstream=list(block.upstream_block_uuids or []),
        pattern=spec,
    )


def _pattern_condition(tests, where: str, problems: List[str]) -> Optional[List[Dict]]:
    """A `where:` mapping as the engine's tests; None with the problems said."""
    if tests is None:
        return []
    if not isinstance(tests, dict):
        problems.append(f'{where} is a mapping of fields to values or tests, such as '
                        '{amount: {gt: 500}}.')
        return None
    found = []
    for name, test in tests.items():
        if not isinstance(test, dict):
            found.append(dict(field=str(name), op='eq', value=test))
            continue
        for op, value in test.items():
            if op not in PATTERN_OPS:
                problems.append(f'{where}: {name} takes {", ".join(PATTERN_OPS)}, not {op}.')
                return None
            if op == 'in' and not isinstance(value, list):
                problems.append(f'{where}: in on {name} takes a list of values.')
                return None
            if op == 'exists' and not isinstance(value, bool):
                problems.append(f'{where}: exists on {name} is true or false.')
                return None
            if op in ('lt', 'le', 'gt', 'ge') and (
                    isinstance(value, bool) or not isinstance(value, (int, float, str))):
                problems.append(f'{where}: {op} on {name} takes a number or a text.')
                return None
            found.append(dict(field=str(name), op=op, value=value))
    return found


def _pattern_spec(pattern, where: str, problems: List[str]) -> Optional[Dict]:
    """The engine's pattern spec of a YAML pattern; None with the problems said."""
    if not isinstance(pattern, dict):
        problems.append(f'{where}: pattern is a mapping with steps and within_seconds.')
        return None
    extra = sorted(set(pattern) - PATTERN_SETTINGS)
    if extra:
        problems.append(f'{where}: pattern takes {", ".join(sorted(PATTERN_SETTINGS))}, not '
                        f'{", ".join(extra)}.')
        return None
    within = pattern.get('within_seconds')
    if isinstance(within, bool) or not isinstance(within, (int, float)) or within <= 0:
        problems.append(f'{where}: pattern within_seconds is a number of seconds above 0.')
        return None
    key_as = pattern.get('key_as')
    if key_as is not None and (not isinstance(key_as, str) or not key_as
                               or key_as in PATTERN_FIELDS):
        problems.append(f'{where}: key_as names the result\'s field for the key, other than '
                        'pattern_start and pattern_end.')
        return None
    reserved = {key_as or 'key', *PATTERN_FIELDS}
    raw_steps = pattern.get('steps')
    if not isinstance(raw_steps, list) or not raw_steps:
        problems.append(f'{where}: pattern steps is a list, such as [{{name: small, where: '
                        '{amount: {lt: 1}}}, {name: large, where: {amount: {gt: 500}}}].')
        return None
    steps, names = [], set()
    for index, step in enumerate(raw_steps, start=1):
        if not isinstance(step, dict) or not isinstance(step.get('name'), str) or \
                not step['name']:
            problems.append(f'{where}: pattern step {index} is a mapping with a name.')
            return None
        name = step['name']
        extra = sorted(set(step) - PATTERN_STEP_SETTINGS)
        if extra:
            problems.append(f'{where}: step {name} takes '
                            f'{", ".join(sorted(PATTERN_STEP_SETTINGS))}, not '
                            f'{", ".join(extra)}.')
            return None
        if name in names:
            problems.append(f'{where}: two steps are named {name}.')
            return None
        if name in reserved:
            problems.append(f'{where}: {name} is a field of every pattern result; name the '
                            'step otherwise.')
            return None
        names.add(name)
        times = step.get('times', 1)
        if isinstance(times, bool) or not isinstance(times, int) or times < 0:
            problems.append(f'{where}: step {name} times is a whole number, 0 for an optional '
                            'step.')
            return None
        absent = step.get('absent', False)
        if not isinstance(absent, bool):
            problems.append(f'{where}: step {name} absent is true or false.')
            return None
        if absent and index != len(raw_steps):
            problems.append(f'{where}: step {name} is absent; only the last step can be.')
            return None
        if absent and (index == 1 or times != 1):
            problems.append(f'{where}: absent step {name} follows another step and takes no '
                            'times.')
            return None
        more = step.get('more', False)
        if not isinstance(more, bool):
            problems.append(f'{where}: step {name} more is true or false.')
            return None
        at_most = step.get('at_most')
        if at_most is not None and (isinstance(at_most, bool) or not isinstance(at_most, int)
                                    or at_most < max(times, 1) or more or absent):
            problems.append(f'{where}: step {name} at_most is a whole number, at least times '
                            'and above 0, and not with more.')
            return None
        varies = more or times == 0 or (at_most is not None and at_most > times)
        if varies and (absent or index == len(raw_steps)):
            problems.append(
                f'{where}: step {name} is the last: an optional step or one that takes more '
                'would never end a match; follow it with a step, or end with an absent one.'
            )
            return None
        tests = _pattern_condition(step.get('where'), f'{where}: step {name} where', problems)
        if tests is None:
            return None
        entry = dict(name=name, when=tests, times=times, absent=absent)
        if more:
            entry['more'] = True
        if at_most is not None:
            entry['at_most'] = at_most
        if step.get('without') is not None:
            if index == len(raw_steps):
                problems.append(f'{where}: step {name} is the last: its without has no step '
                                'after it.')
                return None
            without = _pattern_condition(step['without'], f'{where}: step {name} without',
                                         problems)
            if without is None:
                return None
            entry['without'] = without
        steps.append(entry)
    spec = dict(key=pattern.get('key'), within_ms=int(within * 1000), steps=steps)
    if key_as:
        spec['key_as'] = key_as
    if pattern.get('measures') is not None:
        measures = _pattern_measures(pattern['measures'], steps, key_as or 'key', where,
                                     problems)
        if measures is None:
            return None
        spec['measures'] = measures
    if pattern.get('without') is not None:
        without = _pattern_condition(pattern['without'], f'{where}: pattern without', problems)
        if without is None:
            return None
        spec['without'] = without
    return spec


def _pattern_measures(measures, steps: List[Dict], key_field: str, where: str,
                      problems: List[str]) -> Optional[List[Dict]]:
    """A pattern's `measures:` as the engine's measures; None with the problems said."""
    if not isinstance(measures, dict) or not measures:
        problems.append(f'{where}: pattern measures maps each result field to what it takes, '
                        'such as {large_amount: {last: large.amount}}.')
        return None
    by_name = {step['name']: step for step in steps}
    found = []
    for name, value in measures.items():
        name = str(name)
        if name == key_field:
            problems.append(f'{where}: measure {name} is the key\'s field; name it otherwise.')
            return None
        if value in PATTERN_FIELDS:
            found.append(dict(name=name, how='start' if value == 'pattern_start' else 'end'))
            continue
        how, of = next(iter(value.items())) if isinstance(value, dict) and len(value) == 1 \
            else (None, None)
        if how not in PATTERN_MEASURES or not isinstance(of, str) or not of:
            problems.append(
                f'{where}: measure {name} is pattern_start, pattern_end, or one of '
                f'{", ".join(PATTERN_MEASURES)} of step.field, such as {{sum: small.amount}}.')
            return None
        step, _, field = of.partition('.')
        if step not in by_name:
            problems.append(f'{where}: measure {name} reads {of}, and {step} is not a step '
                            f'({", ".join(by_name)}).')
            return None
        if by_name[step]['absent']:
            problems.append(f'{where}: measure {name} reads step {step}, which is absent: it '
                            'has no event.')
            return None
        if not field and how != 'count':
            problems.append(f'{where}: measure {name} names a field of {step}, such as '
                            f'{{{how}: {step}.amount}}.')
            return None
        entry = dict(name=name, how=how, step=step)
        if field:
            entry['field'] = field
        found.append(entry)
    return found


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


def _json_safe(value):
    return json.loads(json.dumps(value, default=str))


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


# The R of service images (CRAN's Debian repository, trixie-cran46).
IMAGE_R_VERSION = '4.6'


def _r_version_of(folder: Path) -> Optional[str]:
    import tomllib

    try:
        project = tomllib.loads((folder / 'rproject.toml').read_text()).get('project') or {}
    except (OSError, tomllib.TOMLDecodeError):
        return None
    version = str(project.get('r_version') or '').strip()
    return version or None


def _bundle_name(environment: Optional[str]) -> str:
    """The binary of a Rust environment's blocks: mage-blocks, or mage-blocks-<name>."""
    return RUST_BUNDLE if not environment else f'{RUST_BUNDLE}-{environment}'


def _prepare_rust_block(block, project: Path, problems: List[str], where: str,
                        stream: bool = False, environment: Optional[str] = None
                        ) -> Optional[str]:
    from mage_ai.data_preparation.models.block.rust import build as rust_build

    try:
        prepared = rust_build.prepare(
            Path(block.file_path).read_text(), block.type, block.uuid, str(project),
            stream=stream, environment=environment,
        )
    except Exception as error:
        problems.append(f'{where}: {error}')
        return None
    return prepared.crate


VARIABLE_MARK = re.compile(r'__mage_var_([0-9a-f]+)__')
# Rust code that reads the io_config profile the service passes in MAGE_IO_CONFIG.
READS_IO_CONFIG = re.compile(r'Postgres::connect\(\s*\)|MAGE_IO_CONFIG')


def _variable_mark(name: str, default=None) -> str:
    reference = dict(env=name) if default is None else dict(env=name, default=default)
    return f'__mage_var_{json.dumps(reference).encode().hex()}__'


def _io_config_parts(value):
    """value with each text that reads variables replaced by {"$parts": [...]}."""
    if isinstance(value, dict):
        return {str(k): _io_config_parts(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_io_config_parts(v) for v in value]
    if not isinstance(value, str) or not VARIABLE_MARK.search(value):
        return value
    parts, position = [], 0
    for match in VARIABLE_MARK.finditer(value):
        if match.start() > position:
            parts.append(value[position:match.start()])
        parts.append(json.loads(bytes.fromhex(match.group(1))))
        position = match.end()
    if position < len(value):
        parts.append(value[position:])
    return {'$parts': parts}


def compile_io_config(text: str, profile: str) -> Optional[Dict]:
    """
    The io_config.yaml profile with env_var() and mage_secret_var() kept as references
    the service fills in at run time, so no secret is written into the service. None when
    there is no such profile. Raises ValueError for templates a service can't fill in.
    """
    import jinja2
    import yaml

    def unsupported(name):
        def function(*args, **kwargs):
            raise ValueError(
                f'io_config.yaml uses {name}(), which services can\'t fill in for Rust '
                'blocks; read the value with env_var() and set it in the service\'s '
                'environment or with MAGE_SERVICE_SECRETS.'
            )
        return function

    environment = jinja2.Environment(undefined=jinja2.StrictUndefined)
    try:
        rendered = environment.from_string(text).render(
            env_var=_variable_mark,
            mage_secret_var=lambda name: _variable_mark(secret_variable_name(name)),
            **_cloud_secret_marks(),
            json_value=unsupported('json_value'),
        )
    except jinja2.TemplateError as error:
        raise ValueError(f'io_config.yaml has a template services can\'t fill in: {error}')
    config = yaml.safe_load(rendered) or {}
    settings = config.get(profile) if isinstance(config, dict) else None
    if not isinstance(settings, dict):
        return None
    return {k: v for k, v in _io_config_parts(settings).items() if v is not None}


def _rust_io_config(
    block, path: Path, project: Path, problems: List[str], where: str,
) -> Optional[Dict]:
    """The profile a Rust block gets in MAGE_IO_CONFIG, as Mage passes it when it runs."""
    config_path = project / 'io_config.yaml'
    if not config_path.is_file():
        return None
    profile = (block.configuration or {}).get('data_provider_profile') or 'default'
    try:
        return compile_io_config(config_path.read_text(), profile)
    except Exception as error:
        # Only blocks that read the profile need it.
        if READS_IO_CONFIG.search(path.read_text(errors='replace')):
            problems.append(f'{where}: {error}')
        return None


def _triggers(pipeline, notes: List[str], problems: List[str]) -> List[Dict]:
    """The pipeline's triggers from triggers.yaml and the database, read only."""
    from mage_ai.data_preparation.models.triggers import (
        build_triggers,
        get_trigger_configs_by_name,
    )

    by_name: Dict[str, Dict] = {}
    try:
        configs = get_trigger_configs_by_name(pipeline.uuid)
        for trigger in build_triggers(list(configs.values()), pipeline.uuid):
            by_name[trigger.name] = dict(
                origin='triggers.yaml',
                schedule_type=str(getattr(trigger.schedule_type, 'value', trigger.schedule_type)),
                schedule_interval=trigger.schedule_interval,
                start_time=trigger.start_time,
                status=str(getattr(trigger.status, 'value', trigger.status)),
                variables=trigger.variables or {},
                settings=trigger.settings or {},
            )
    except Exception as error:
        notes.append(f'Pipeline {pipeline.uuid}: triggers.yaml could not be read: {error}')
    try:
        from mage_ai.orchestration.db import db_connection
        from mage_ai.orchestration.db.models.schedules import PipelineSchedule

        db_connection.start_session()
        # A project whose server never started has a database without tables: no triggers.
        from sqlalchemy import inspect as sqlalchemy_inspect

        has_table = sqlalchemy_inspect(db_connection.session.get_bind()).has_table(
            PipelineSchedule.__tablename__,
        )
        schedules = PipelineSchedule.query.filter(
            PipelineSchedule.pipeline_uuid == pipeline.uuid,
        ).all() if has_table else []
        for schedule in schedules:
            stored = dict(
                origin='database',
                schedule_type=str(getattr(schedule.schedule_type, 'value', schedule.schedule_type)),
                schedule_interval=schedule.schedule_interval,
                start_time=schedule.start_time,
                status=str(getattr(schedule.status, 'value', schedule.status)),
                variables=schedule.variables or {},
                settings=schedule.settings or {},
            )
            existing = by_name.get(schedule.name)
            if existing and (
                existing['schedule_interval'] != stored['schedule_interval']
                or existing['status'] != stored['status']
            ):
                notes.append(
                    f'Pipeline {pipeline.uuid}, trigger {schedule.name}: triggers.yaml and the '
                    'database disagree; the database, which Mage runs, is exported.'
                )
            by_name[schedule.name] = stored
    except Exception as error:
        notes.append(
            f'Pipeline {pipeline.uuid}: the trigger database could not be read '
            f'({str(error).splitlines()[0][:300]}); only triggers.yaml is exported.'
        )

    triggers = []
    for trigger_name, trigger in sorted(by_name.items()):
        kind = trigger['schedule_type']
        if kind == 'after_run':
            settings = trigger['settings'] or {}
            triggers.append(dict(
                name=trigger_name,
                kind='after_run',
                schedule=None,
                start_time=None,
                timezone='UTC',
                active=trigger['status'] == 'active',
                variables=_json_safe(trigger['variables']),
                skip_if_previous_running=bool(settings.get('skip_if_previous_running')),
                after_pipeline=settings.get('after_pipeline'),
                after_status=(settings.get('after_status') or 'completed').lower(),
            ))
            continue
        if kind not in ('time', 'api'):
            notes.append(
                f'Pipeline {pipeline.uuid}, trigger {trigger_name}: {kind} triggers are not '
                'exported; call the API instead.'
            )
            continue
        interval = trigger['schedule_interval']
        if kind == 'time' and interval in (None, '', '@always_on'):
            notes.append(
                f'Pipeline {pipeline.uuid}, trigger {trigger_name}: schedule {interval!r} is not '
                'exported.'
            )
            continue
        if kind == 'time' and trigger['settings'].get('landing_time_enabled'):
            notes.append(
                f'Pipeline {pipeline.uuid}, trigger {trigger_name}: its landing time is not '
                'exported; the service starts runs at each interval instead.'
            )
        start = trigger['start_time']
        if isinstance(start, datetime):
            if start.tzinfo is None:
                start = start.replace(tzinfo=timezone.utc)
            start = start.isoformat()
        triggers.append(dict(
            name=trigger_name,
            kind=kind,
            schedule=interval if kind == 'time' else None,
            start_time=start or None,
            timezone='UTC',
            active=trigger['status'] == 'active',
            variables=_json_safe(trigger['variables']),
            skip_if_previous_running=bool(trigger['settings'].get('skip_if_previous_running')),
        ))
    return triggers


SECRET_HINTS = ('PASS', 'SECRET', 'TOKEN', 'KEY', 'CREDENTIAL', 'PRIVATE', 'AUTH')
ENV_VAR_TEMPLATE = re.compile(r"""env_var\(\s*['"]([A-Za-z_][A-Za-z0-9_]*)['"]""")
SECRET_VAR_TEMPLATE = re.compile(r"""mage_secret_var\(\s*['"]([^'"]+)['"]""")
# Cloud secret functions in io_config.yaml or stream settings: aws_secret_var('<id>'),
# azure_secret_var('<name>'), gcp_secret_var('<secret>'[, '<key>']), ibm_secret_var('<id>'
# [, '<field>']). A second argument that is not text (aws_secret_var's cached) is no key.
CLOUD_SECRET_VAR_TEMPLATE = re.compile(
    r"\b(aws|azure|gcp|ibm)_secret_var\(\s*['\"]([^'\"]+)['\"]"
    r"(?:\s*,\s*['\"]([^'\"]+)['\"])?"
)


def _cloud_secret_marks() -> Dict:
    """The cloud secret functions for compiling settings: references to the variables the
    service fetches at start-up."""
    def mark(provider):
        def function(secret_id, *args):
            field = args[0] if args and isinstance(args[0], str) else None
            return _variable_mark(cloud_secret_variable_name(provider, secret_id, field))
        return function
    return {name: mark(provider) for name, provider in CLOUD_SECRET_FUNCTIONS.items()}


def _environment_reads(path: Path, project: Path) -> List[Tuple[str, bool, bool, str]]:
    """(name, required, secret, file) for each environment variable a file reads."""
    label = str(path.relative_to(project))
    text = path.read_text(errors='replace')
    reads = []
    if path.suffix in ('.yaml', '.yml'):
        reads += [(name, False, False) for name in ENV_VAR_TEMPLATE.findall(text)]
        reads += [(secret_variable_name(name), True, True)
                  for name in SECRET_VAR_TEMPLATE.findall(text)]
        reads += [(cloud_secret_variable_name(provider, secret_id, key or None), True, True)
                  for provider, secret_id, key in CLOUD_SECRET_VAR_TEMPLATE.findall(text)]
        return [(n, r, s, label) for n, r, s in reads]
    try:
        tree = ast.parse(text, str(path))
    except SyntaxError:
        return []

    def is_environ(node) -> bool:
        return (isinstance(node, ast.Attribute) and node.attr == 'environ'
                and isinstance(node.value, ast.Name) and node.value.id == 'os')

    for node in ast.walk(tree):
        if isinstance(node, ast.Call) and node.args and isinstance(node.args[0], ast.Constant) \
                and isinstance(node.args[0].value, str):
            func = node.func
            name = node.args[0].value
            if isinstance(func, ast.Attribute) and (
                (func.attr == 'getenv' and isinstance(func.value, ast.Name)
                 and func.value.id == 'os')
                or (func.attr == 'get' and is_environ(func.value))
            ):
                reads.append((name, False, False))
            elif isinstance(func, ast.Name) and func.id == 'env_var':
                reads.append((name, False, False))
        elif isinstance(node, ast.Subscript) and is_environ(node.value) \
                and isinstance(node.slice, ast.Constant) and isinstance(node.slice.value, str):
            reads.append((node.slice.value, True, False))
    return [(n, r, s, label) for n, r, s in reads]


# Code that reads io_config.yaml: Python loaders, SQL blocks, R's database and S3 helpers
# and Rust's io_config profiles.
READS_IO_CONFIG_FILE = re.compile(
    r'io_config|ConfigFileLoader|\b(db_connect|read_sql|write_table|read_s3|write_s3|'
    r's3_filesystem)\(|mage::postgres|Postgres::connect'
)


def _uses_io_config(capture_: Capture) -> bool:
    for path in capture_.files:
        if path.suffix == '.sql':
            return True
        if path.suffix in ('.py', '.r', '.R', '.rs') and READS_IO_CONFIG_FILE.search(
            path.read_text(errors='replace'),
        ):
            return True
    return False


PROFILE_LITERAL = re.compile(r"""['"]([A-Za-z0-9_][A-Za-z0-9_.\-]*)['"]""")
PROFILE_SETTING = re.compile(r'^\s*data_provider_profile:\s*[\'"]?([^\s\'"#]+)', re.M)


def _io_config_profiles(path: Path) -> Dict[str, Set[str]]:
    """{profile: the environment variables its values read} from io_config.yaml."""
    try:
        content = yaml.safe_load(path.read_text(errors='replace')) or {}
    except yaml.YAMLError:
        return {}
    def strings(value) -> Iterable[str]:
        if isinstance(value, str):
            yield value
        elif isinstance(value, dict):
            for item in value.values():
                yield from strings(item)
        elif isinstance(value, list):
            for item in value:
                yield from strings(item)

    profiles = {}
    for name, value in content.items() if isinstance(content, dict) else []:
        if isinstance(value, dict):
            profiles[str(name)] = {
                found for text in strings(value) for found in ENV_VAR_TEMPLATE.findall(text)
            }
    return profiles


def _profiles_used(capture_: Capture, profiles: Iterable[str]) -> Set[str]:
    """
    The io_config.yaml profiles the exported code names: as a string in a block or a module
    (ConfigFileLoader(path, 'warehouse'), mage::postgres profiles, R helpers), or as a SQL
    block's data_provider_profile in its pipeline's metadata.yaml.
    """
    profiles = set(profiles)
    named: Set[str] = set()
    for path in capture_.files:
        if path.suffix in ('.py', '.r', '.R', '.rs', '.sql'):
            named.update(PROFILE_LITERAL.findall(path.read_text(errors='replace')))
    for pipeline in capture_.manifest.get('pipelines') or []:
        metadata = capture_.project / 'pipelines' / pipeline['uuid'] / 'metadata.yaml'
        if metadata.is_file():
            text = metadata.read_text(errors='replace')
            named.update(PROFILE_SETTING.findall(text))
            if not pipeline.get('stream') and \
                    any(b['language'] == 'sql' for b in pipeline['blocks']) and \
                    'data_provider_profile' not in text:
                named.add('default')
    return named & profiles


def _environment(capture_: Capture) -> List[Dict]:
    """
    The environment variables the exported code reads. Those of io_config.yaml are
    connection settings, all of them secret: hosts, users and databases as well as
    passwords. Those of a profile the code names are required, since the blocks connect with
    them; those of other profiles are listed as optional, with a note.
    """
    variables: Dict[str, Dict] = {}
    io_config_used = _uses_io_config(capture_)

    def add(name, required, secret, label):
        if name.startswith('MAGE_SERVICE_'):
            return
        entry = variables.setdefault(name, dict(
            name=name, secret=False, required=False, used_by=[],
        ))
        entry['required'] = entry['required'] or required
        entry['secret'] = entry['secret'] or secret or any(
            hint in name.upper() for hint in SECRET_HINTS
        )
        if label not in entry['used_by']:
            entry['used_by'].append(label)

    for path in sorted(capture_.files):
        if path.suffix not in ('.py', '.yaml', '.yml'):
            continue
        if path.name == 'io_config.yaml' and path.parent == capture_.project:
            if not io_config_used:
                # Only the profiles' variables matter, and no exported code reads a profile.
                continue
            profiles = _io_config_profiles(path)
            used = _profiles_used(capture_, profiles)
            for profile in sorted(profiles):
                for name in sorted(profiles[profile]):
                    add(name, profile in used, True, f'io_config.yaml ({profile})')
            unused = sorted(p for p in profiles if p not in used and profiles[p])
            if unused:
                capture_.notes.append(
                    'io_config.yaml profiles no exported block names: '
                    f'{", ".join(unused)}; their variables are listed as optional.'
                )
            # Secrets read with mage_secret_var in io_config.yaml stay required.
            for name, required, secret, label in _environment_reads(path, capture_.project):
                if secret:
                    add(name, required, secret, label)
            continue
        for name, required, secret, label in _environment_reads(path, capture_.project):
            add(name, required, secret, label)
        if path.suffix == '.py':
            for name, required, secret, label in _client_reads(path, capture_.project):
                add(name, required, secret, label)
    # Stream connector settings: only the engine reads them, so they are not in used_by,
    # which decides what reaches block processes.
    for stream in capture_.streams:
        for connector in [stream['source'], *stream['sinks']]:
            for name, secret, required in _references(connector['config']):
                if name.startswith('MAGE_SERVICE_'):
                    continue
                entry = variables.setdefault(name, dict(
                    name=name, secret=False, required=False, used_by=[],
                ))
                entry['required'] = entry['required'] or required
                entry['secret'] = entry['secret'] or secret or any(
                    hint in name.upper() for hint in SECRET_HINTS
                )
                entry.setdefault('connectors', [])
                if connector['name'] not in entry['connectors']:
                    entry['connectors'].append(connector['name'])
    # Variables of the cloud secret functions: the service fetches them itself.
    for path in sorted(capture_.files | capture_.stream_files):
        if path.suffix not in ('.yaml', '.yml') or not path.is_file():
            continue
        text = path.read_text(errors='replace')
        for provider, secret_id, key in CLOUD_SECRET_VAR_TEMPLATE.findall(text):
            name = cloud_secret_variable_name(provider, secret_id, key or None)
            if name in variables:
                variables[name]['source'] = cloud_secret_source(provider, secret_id, key or None)
    return [variables[name] for name in sorted(variables)]


def _references(value, path: Tuple[str, ...] = ()) -> List[Tuple[str, bool, bool]]:
    """(variable, secret, required) for each environment reference in connector settings."""
    found: List[Tuple[str, bool, bool]] = []
    if isinstance(value, dict) and '$parts' in value:
        secret = (tuple(path[-2:]) in SECRET_SETTINGS
                  or (len(path) == 1 and path[0] in SECRET_KEYS))
        for part in value['$parts']:
            if isinstance(part, dict) and part.get('env'):
                found.append((part['env'], secret, 'default' not in part))
    elif isinstance(value, dict):
        for key, item in value.items():
            found.extend(_references(item, path + (str(key),)))
    elif isinstance(value, list):
        for item in value:
            found.extend(_references(item, path))
    return found


# Variables MageML's own clients read when a block does not pass the value: (module, class,
# argument that replaces the variable, [(variable, required, secret)]).
CLIENT_VARIABLES = (
    ('mage_ai.feature_stores.feast', 'FeastClient', 'url',
     [('FEAST_URL', True, False), ('FEAST_TOKEN', False, True)]),
)


def _client_reads(path: Path, project: Path) -> List[Tuple[str, bool, bool, str]]:
    """The variables of the MageML clients a file uses, such as FeastClient's FEAST_URL."""
    try:
        text = path.read_text(encoding='utf-8')
    except (OSError, UnicodeDecodeError):
        return []
    reads = []
    for module, name, argument, names in CLIENT_VARIABLES:
        if module not in text or f'{name}(' not in text:
            continue
        passed = re.search(rf'{name}\([^)]*\b{argument}\s*=', text) is not None
        label = f'{name} in {path.relative_to(project)}'
        for variable, required, secret in names:
            reads.append((variable, required and not passed, secret, label))
    return reads


def _imports(path: Path) -> Set[str]:
    try:
        tree = ast.parse(path.read_text(), str(path))
    except (SyntaxError, UnicodeDecodeError):
        return set()
    names = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            names.update(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module and node.level == 0:
            names.add(node.module)
    return names


def _include_shared_code(capture_: Capture, problems: List[str]) -> None:
    """Adds the project modules that the exported Python files import, transitively."""
    project = capture_.project
    seen: Set[Path] = set()
    queue = [p for p in capture_.files if p.suffix == '.py']
    while queue:
        path = queue.pop()
        if path in seen:
            continue
        seen.add(path)
        for module in _imports(path):
            parts = module.split('.')
            if parts[0] == project.name:
                parts = parts[1:]
            if not parts or parts[0] in SKIPPED_PROJECT_DIRS:
                continue
            candidate = project.joinpath(*parts)
            found = []
            if candidate.with_suffix('.py').is_file():
                found.append(candidate.with_suffix('.py'))
            if candidate.is_dir():
                found.extend(p for p in candidate.rglob('*.py') if '__pycache__' not in p.parts)
            # Each package's __init__.py on the way, so the import resolves.
            for depth in range(1, len(parts)):
                init = project.joinpath(*parts[:depth], '__init__.py')
                if init.is_file():
                    found.append(init)
            for item in found:
                if item not in capture_.files:
                    capture_.files.add(item)
                    queue.append(item)


# A quoted string in a block's code: a candidate path of a file the block reads.
_STRING_LITERAL = re.compile(r"""(["'])((?:(?!\1)[^\n\\]){2,300})\1""")
# Code the export already follows by imports, or writes itself.
_CODE_SUFFIXES = {'.py', '.r', '.rs', '.sql'}
_MODULE_SUFFIXES = {'.py', '.r', '.rs'}


def _size(path: Path) -> int:
    if path.is_file():
        return path.stat().st_size
    return sum(p.stat().st_size for p in path.rglob('*') if p.is_file())


def _human(size: int) -> str:
    for unit in ('bytes', 'KB', 'MB', 'GB'):
        if size < 1024 or unit == 'GB':
            return f'{size:.0f} {unit}' if unit == 'bytes' else f'{size:.1f} {unit}'
        size /= 1024
    return f'{size} bytes'


def _include_artifacts(capture_: Capture, includes: List[str], problems: List[str]) -> None:
    """
    Model and data files the blocks read: every existing project file or folder a block
    names in a string, such as load_artifact('models/churn.cbm'), and each --include path.
    """
    from mage_ai.pipeline_services.models import ARTIFACT_LOADERS

    project = capture_.project
    found: Dict[Path, str] = {}
    # Files a Python block or --include names: their reading package goes in the image.
    python_reads: Set[Path] = set()
    for name in includes:
        candidate = project / os.path.normpath(name)
        if not candidate.resolve().is_relative_to(project.resolve()):
            problems.append(f'--include {name}: the path is outside the project.')
        elif not candidate.exists():
            problems.append(f'--include {name}: there is no such file or folder in the project.')
        else:
            found[candidate] = 'with --include'
            python_reads.add(candidate)
    for path in sorted(capture_.files):
        if path.suffix.lower() not in _CODE_SUFFIXES:
            continue
        try:
            text = path.read_text(encoding='utf-8')
        except (OSError, UnicodeDecodeError):
            continue
        for _, literal in _STRING_LITERAL.findall(text):
            name = literal.strip()
            if name.startswith('./'):
                name = name[2:]
            parts = Path(name).parts
            if not parts or name.startswith('/') or '..' in parts:
                continue
            if parts[0] in SKIPPED_PROJECT_DIRS:
                continue
            candidate = project / name
            try:
                exists = candidate.exists()
            except OSError:
                continue
            # Modules are imported and blocks are captured; SQL files a helper reads, such as
            # read_sql('sql/orders.sql'), are data the image needs.
            if not exists or candidate.suffix.lower() in _MODULE_SUFFIXES or \
                    candidate == project:
                continue
            candidate = project / os.path.normpath(name)
            found.setdefault(candidate, f'named in {path.relative_to(project)}')
            if path.suffix == '.py':
                python_reads.add(candidate)
    included = []
    for candidate, why in sorted(found.items()):
        files = [candidate] if candidate.is_file() else [
            p for p in candidate.rglob('*') if p.is_file() and '__pycache__' not in p.parts
        ]
        capture_.files.update(files)
        module = ARTIFACT_LOADERS.get(candidate.suffix.lower(), (None, None))[1]
        if module and candidate in python_reads:
            capture_.artifact_modules.add(module)
        included.append((candidate, why))
    # A note per file, or one for them all when there are many, so they do not bury the
    # other notes.
    if len(included) > 3:
        size = sum(_size(c) for c, _ in included)
        capture_.notes.append(
            f'Included {len(included)} files the blocks name ({_human(size)}): '
            f'{", ".join(str(c.relative_to(project)) for c, _ in included)}.'
        )
    else:
        for candidate, why in included:
            capture_.notes.append(
                f'Included {candidate.relative_to(project)} ({_human(_size(candidate))}), '
                f'{why}.'
            )


def _local_install(dist) -> bool:
    """Installed from a local directory, so pip cannot fetch it by name and version."""
    try:
        direct = json.loads(dist.read_text('direct_url.json') or '{}')
    except (json.JSONDecodeError, OSError):
        return False
    return 'dir_info' in direct


# The map of installed files to their distributions, with the state of sys.path it was read
# from. Reading it takes seconds; the app previews an export each time a pipeline is chosen.
# The lock makes those previews and an export wait for one read instead of each reading it.
_owners_cache: Dict[str, Any] = {}
_owners_lock = threading.Lock()


def _environment_fingerprint() -> Tuple:
    """
    The package folders on sys.path with their modification times. Installing, upgrading or
    removing a package adds or removes a .dist-info folder, which changes its folder's time.
    Other entries are left out: an export adds the project's folder to sys.path.
    """
    entries = []
    for entry in sorted(set(sys.path)):
        if not entry.rstrip(os.sep).endswith(('site-packages', 'dist-packages')):
            continue
        try:
            entries.append((entry, os.stat(entry).st_mtime_ns))
        except OSError:
            entries.append((entry, None))
    return tuple(entries)


def _file_owners() -> Dict[str, Tuple[str, str]]:
    fingerprint = _environment_fingerprint()
    with _owners_lock:
        if _owners_cache.get('fingerprint') != fingerprint:
            _owners_cache['owners'] = _read_file_owners()
            _owners_cache['fingerprint'] = fingerprint
        return _owners_cache['owners']


def owner_key(path: str) -> str:
    """
    A file's key in the owners map: its folder resolved, its name kept. Resolving every file
    took seconds; a package installed as links to a cache (uv's symlink mode) links files,
    so the file itself stays unresolved on both sides.
    """
    folder, name = os.path.split(os.path.abspath(path))
    return os.path.join(os.path.realpath(folder), name)


def _installed_files(dist) -> List[str]:
    """
    The paths a distribution installed, relative to its folder, read from RECORD as text.
    dist.files checks each file exists, one stat per file of every package.
    """
    record = dist.read_text('RECORD')
    if record is None:
        return [str(file) for file in dist.files or []]
    return [row[0] for row in csv.reader(record.splitlines()) if row]


def _read_file_owners() -> Dict[str, Tuple[str, str]]:
    owners: Dict[str, Tuple[str, str]] = {}
    seen: Set[str] = set()
    for dist in importlib.metadata.distributions():
        # Each read of dist.version parses the distribution's METADATA again.
        metadata = dist.metadata
        name = (metadata['Name'] or '').lower().replace('_', '-')
        # The first distribution of a name on sys.path is the one Python imports. With the
        # importlib_metadata backport imported, every distribution is listed twice.
        if not name or name in seen:
            continue
        seen.add(name)
        if _local_install(dist):
            continue
        version = metadata['Version']
        try:
            base = os.path.realpath(dist.locate_file(''))
        except (OSError, ValueError):
            continue
        folders: Dict[str, str] = {}
        for text in _installed_files(dist):
            # Editable installs load a finder module at start-up; it is not a dependency.
            if not text.endswith(('.py', '.so', '.pyd', '.pyc')) or '__editable__' in text:
                continue
            folder, file_name = os.path.split(text)
            # Folders resolved once each: RECORD can climb out of site-packages with `..`.
            if folder not in folders:
                folders[folder] = os.path.realpath(os.path.join(base, folder))
            owners[os.path.join(folders[folder], file_name)] = (name, version)
    return owners


# Packages MageML's own modules import inside functions.
LAZY_IMPORTS = {
    'mage_ai.feature_stores.feast': ['requests'],
}


def _requirements(capture_: Capture) -> Dict[str, str]:
    """
    The distributions the blocks' imports load, pinned to the versions in this environment.
    A subprocess imports the modules the blocks import, never the blocks themselves.
    """
    modules: Set[str] = set()
    for path in capture_.files:
        if path.suffix == '.py':
            modules.update(_imports(path))
    project_name = capture_.project.name
    local_tops = {p.name for p in capture_.project.iterdir()} | {project_name}
    candidates = sorted(
        m for m in modules
        if m.split('.')[0] not in local_tops and m.split('.')[0] not in sys.stdlib_module_names
    )
    # Batch blocks pass tables as Arrow and the worker reads them with pandas; stream blocks
    # pass JSON messages, so a stream-only service gets them only when its blocks import them.
    batch = any(not p.get('stream') for p in capture_.manifest['pipelines'])
    if batch:
        candidates += ['pyarrow', 'pandas']
    candidates += sorted(capture_.artifact_modules)
    # MageML modules that import a package inside a function, which the import below misses.
    for module, packages in LAZY_IMPORTS.items():
        if module in modules:
            candidates += packages
    if any(b['language'] == 'sql' for b in _batch_blocks(capture_.manifest)):
        # What the SQL runner imports to render queries and use PostgreSQL.
        candidates += [
            'jinja2', 'inflection', 'mage_ai.io.config',
            'mage_ai.data_preparation.shared.utils', 'mage_ai.data_preparation.templates.utils',
        ]
        providers = {
            (b.get('configuration') or {}).get('data_provider')
            for b in _batch_blocks(capture_.manifest) if b['language'] == 'sql'
        }
        if 'postgres' in providers:
            candidates += ['psycopg2', 'mage_ai.io.postgres', 'mage_ai.io.postgres_types']
        if 'mysql' in providers:
            candidates += ['mysql.connector', 'mage_ai.io.mysql']
        if 'duckdb' in providers:
            candidates += ['duckdb', 'mage_ai.io.duckdb']
        if 'clickhouse' in providers:
            candidates += ['clickhouse_connect', 'mage_ai.io.clickhouse']
        if 'trino' in providers:
            candidates += ['trino', 'mage_ai.io.trino', 'mage_ai.io.trino_types']
        if 'bigquery' in providers:
            # db_dtypes: the client's to_dataframe needs it for DATE and TIME columns.
            candidates += ['google.cloud.bigquery', 'db_dtypes', 'mage_ai.io.bigquery']
        if 'snowflake' in providers:
            candidates += ['snowflake.connector', 'mage_ai.io.snowflake']
        if 'redshift' in providers:
            candidates += ['redshift_connector', 'mage_ai.io.redshift']
        if 'db2' in providers:
            candidates += ['ibm_db', 'ibm_db_dbi', 'mage_ai.io.db2']
        if 'druid' in providers:
            candidates += ['pydruid', 'pydruid.db.api', 'mage_ai.io.druid']
        if 'sqlserver' in providers:
            # pymssql and its SQLAlchemy dialect, for the blocks' tables.
            candidates += ['pymssql', 'sqlalchemy.dialects.mssql.pymssql', 'mage_ai.io.mssql']
    if capture_.needs_r:
        # What Mage's R runner imports to pass tables and database settings to R.
        candidates += [
            'polars', 'simplejson', 'yaml', 'jinja2', 'mage_ai.shared.parsers',
            'mage_ai.shared.processes', 'mage_ai.io.config',
            'mage_ai.data_preparation.shared.utils',
        ]
    # Modules loaded before the imports came from start-up (.pth files such as ibm_db's DLL
    # hook): they count only when a candidate names them.
    script = textwrap.dedent('''
        import importlib, json, os, sys
        names = sys.argv[1:]
        preloaded = set(sys.modules)
        failed = []
        for name in names:
            try:
                importlib.import_module(name)
            except Exception as error:
                failed.append([name, f"{type(error).__name__}: {error}"])
        wanted = set(names)
        for name in names:
            parts = name.split('.')
            wanted.update('.'.join(parts[:i]) for i in range(1, len(parts)))
        files = sorted({
            os.path.abspath(module.__file__)
            for key, module in list(sys.modules.items())
            if getattr(module, '__file__', None)
            and (key not in preloaded or key in wanted
                 or any(key.startswith(name + '.') for name in names))
        })
        print(json.dumps(dict(files=files, failed=failed)))
    ''')
    result = subprocess.run(
        [sys.executable, '-c', script, *candidates],
        capture_output=True, text=True, timeout=600,
        env={**os.environ, 'MAGE_REPO_PATH': str(capture_.project)},
    )
    try:
        report = json.loads(result.stdout.strip().splitlines()[-1])
    except (IndexError, json.JSONDecodeError):
        raise ExportError([f'Resolving the blocks\' packages failed:\n{result.stderr[-2000:]}'])
    for name, error in report['failed']:
        capture_.unresolved_imports.add(name)
        capture_.notes.append(
            f'Import {name} failed in this environment ({error}); add its package to the '
            'project requirements.txt if the blocks need it.'
        )
    # The distribution that installed each loaded file. Namespace packages such as
    # `google` are shared by many distributions; matching by module name pulled in every
    # Google client.
    owners = _file_owners()
    pinned: Dict[str, str] = {}
    for path in report['files']:
        owner = owners.get(owner_key(path))
        if owner is None:
            continue
        name, version = owner
        if name not in EXCLUDED_DISTRIBUTIONS:
            pinned[name] = version
    for name in BASE_PACKAGES if batch else ():
        pinned.setdefault(name, importlib.metadata.version(name))
    # Dependencies of the pinned distributions, so pip resolves nothing differently.
    pending = list(pinned)
    while pending:
        dist = pending.pop()
        try:
            requires = importlib.metadata.requires(dist) or []
        except importlib.metadata.PackageNotFoundError:
            continue
        for requirement in requires:
            if 'extra ==' in requirement:
                continue
            marker_free = requirement.split(';')[0]
            match = re.match(r'\s*([A-Za-z0-9_.\-]+)', marker_free)
            if not match:
                continue
            dep = match.group(1).lower().replace('_', '-')
            if dep in pinned or dep in EXCLUDED_DISTRIBUTIONS:
                continue
            if ';' in requirement:
                # Platform markers (Windows, older Pythons) are evaluated by pip in the image.
                continue
            try:
                pinned[dep] = importlib.metadata.version(dep)
                pending.append(dep)
            except importlib.metadata.PackageNotFoundError:
                continue
    return dict(sorted(pinned.items()))


# ---- writing the build context -------------------------------------------------------


def _kept_on_export(name: str) -> bool:
    """
    Files of the user in an export folder: the filled-in environment, a private index's
    credentials for the build (uv.env), local data, and the git repository when the folder
    is kept as one, so exporting again shows as a diff.
    """
    return name in ('data', '.git', 'uv.env') or (
        (name == '.env' or name.startswith('.env.')) and name != '.env.example'
    )


def write(capture_: Capture, out: str, force: bool = False) -> Path:
    out_dir = Path(out).resolve()
    if out_dir.exists() and any(out_dir.iterdir()):
        if not force and not (out_dir / 'service.json').exists():
            raise ExportError([
                f'{out_dir} is not empty and holds no earlier export; choose another directory '
                'or pass --force.'
            ])
        for child in out_dir.iterdir():
            if _kept_on_export(child.name):
                continue
            if child.is_dir() and not child.is_symlink():
                shutil.rmtree(child)
            else:
                child.unlink()
    out_dir.mkdir(parents=True, exist_ok=True)

    project_out = out_dir / capture_.project.name
    for path in sorted(capture_.files):
        target = project_out / path.relative_to(capture_.project)
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(path, target)
    model_requirements = _embed_models(capture_, out_dir)
    (out_dir / 'service.json').write_text(json.dumps(capture_.manifest, indent=2) + '\n')

    if capture_.needs_python:
        _copy_mage_python(out_dir / 'python' / 'mage_ai')
        dependencies = [f'{name}=={version}' for name, version in capture_.requirements.items()]
        dependencies += model_requirements
        dependencies += _project_requirements(capture_, set(capture_.requirements))
        _write_python_lock(capture_, out_dir, dependencies)
    for name, merged in sorted(capture_.merged_workers.items()):
        # The exact versions of the merged workers; installed with uv pip sync.
        target = out_dir / 'workers' / name
        target.mkdir(parents=True, exist_ok=True)
        (target / 'requirements.txt').write_text(merged['resolved'])
        (target / '.python-version').write_text(f"{merged['python']}\n")
    for alias, worker in sorted(capture_.extra_workers.items()):
        target = out_dir / 'workers' / alias
        target.mkdir(parents=True, exist_ok=True)
        for name in ('pyproject.toml', 'uv.lock', '.python-version'):
            if (Path(worker.definition) / name).is_file():
                shutil.copy2(Path(worker.definition) / name, target / name)
    if capture_.rust_blocks:
        # The image builds every environment with --locked only when every lock allows it.
        capture_.rust_locked = all([
            _copy_rust_workspace(capture_, out_dir / _rust_folder(environment), environment)
            for environment in _rust_environments_used(capture_)
        ])
    if capture_.r_project is not None:
        (out_dir / 'r').mkdir(parents=True, exist_ok=True)
        for name in ('rproject.toml', 'rv.lock', R_SYSTEM_PACKAGES):
            if (capture_.r_project / name).is_file():
                shutil.copy2(capture_.r_project / name, out_dir / 'r' / name)
    for environment, folder in sorted(capture_.r_environments.items()):
        # Where block_environments finds it in the image: <project>/r_environments/<name>.
        target = out_dir / 'r_environments' / environment
        target.mkdir(parents=True, exist_ok=True)
        for name in ('rproject.toml', 'rv.lock', R_SYSTEM_PACKAGES):
            if (folder / name).is_file():
                shutil.copy2(folder / name, target / name)
    _copy_service_source(out_dir / 'build' / 'mage_service')
    (out_dir / 'Dockerfile').write_text(_dockerfile(capture_))
    (out_dir / '.dockerignore').write_text(
        '**/__pycache__\n**/target\n**/.venv\ndata/\n.tekton/\n.github/\n.git/\ndeploy/\n.env\n'
        '.env.*\n'
        'uv.env\n'
    )
    (out_dir / '.gitignore').write_text(
        '# The folder can be its own repository: export again into it and commit the diff.\n'
        '.env\n.env.*\n!.env.example\nuv.env\ndata/\n**/__pycache__/\n**/target/\n'
    )
    (out_dir / 'compose.yaml').write_text(_compose(capture_))
    (out_dir / 'README.md').write_text(_readme(capture_))
    (out_dir / '.env.example').write_text(_env_example(capture_))
    _write_deploy_files(capture_, out_dir)
    (out_dir / 'report.txt').write_text(report(capture_))
    _write_manifest(capture_, out_dir)
    return out_dir



def _locked_packages(folder: Path) -> Dict[str, str]:
    """Package versions in an export's uv.lock."""
    import tomllib

    path = folder / 'uv.lock'
    if not path.is_file():
        return {}
    lock = tomllib.loads(path.read_text())
    return {
        package['name']: package.get('version', '')
        for package in lock.get('package', [])
        if 'version' in package
    }


# Folders of an export that hold MageML's own code; a change there is counted, not listed.
MAGEML_FOLDERS = ('python/', 'build/')


def compare(old: str, new: str) -> List[str]:
    """
    What changed between two exports, from their manifest.json and uv.lock: MageML, Python
    and uv, the Python packages, the models, and the files.
    """
    old_dir, new_dir = Path(old).resolve(), Path(new).resolve()
    manifests = []
    for folder in (old_dir, new_dir):
        path = folder / 'manifest.json'
        if not path.is_file():
            raise ExportError([
                f'{folder} has no manifest.json: export it with this MageML version first.',
            ])
        manifests.append(json.loads(path.read_text()))
    before, after = manifests
    lines: List[str] = []

    def changed(label, a, b):
        if a != b:
            lines.append(f'{label}: {a or "-"} -> {b or "-"}')

    changed('MageML', (before.get('mageml') or {}).get('version'),
            (after.get('mageml') or {}).get('version'))
    changed('MageML commit', (before.get('mageml') or {}).get('commit'),
            (after.get('mageml') or {}).get('commit'))
    changed('Project commit', (before.get('project') or {}).get('commit'),
            (after.get('project') or {}).get('commit'))
    changed('Python', before.get('python'), after.get('python'))
    changed('uv', before.get('uv'), after.get('uv'))

    old_packages, new_packages = _locked_packages(old_dir), _locked_packages(new_dir)
    package_lines = []
    for name in sorted(set(old_packages) | set(new_packages)):
        a, b = old_packages.get(name), new_packages.get(name)
        if a == b:
            continue
        if a is None:
            package_lines.append(f'  + {name}=={b}')
        elif b is None:
            package_lines.append(f'  - {name}=={a}')
        else:
            package_lines.append(f'  ~ {name} {a} -> {b}')
    if package_lines:
        lines.append(f'Python packages ({len(package_lines)}):')
        lines.extend(package_lines)

    old_models = {m['name']: m for m in before.get('models') or []}
    new_models = {m['name']: m for m in after.get('models') or []}
    model_lines = []
    for name in sorted(set(old_models) | set(new_models)):
        a, b = old_models.get(name), new_models.get(name)
        if a is None:
            model_lines.append(f"  + {name} {b.get('uri')} (version {b.get('version') or '-'})")
        elif b is None:
            model_lines.append(f"  - {name} {a.get('uri')}")
        elif a.get('sha256') != b.get('sha256') or a.get('uri') != b.get('uri'):
            model_lines.append(
                f"  ~ {name} {a.get('uri')} version {a.get('version') or '-'} -> "
                f"{b.get('uri')} version {b.get('version') or '-'}"
            )
    if model_lines:
        lines.append(f'Models ({len(model_lines)}):')
        lines.extend(model_lines)

    old_files, new_files = before.get('files') or {}, after.get('files') or {}
    file_lines, mageml_changes = [], 0
    for path in sorted(set(old_files) | set(new_files)):
        a, b = old_files.get(path), new_files.get(path)
        if a == b or path in ('manifest.json',):
            continue
        if path.startswith(MAGEML_FOLDERS):
            mageml_changes += 1
            continue
        mark = '+' if a is None else '-' if b is None else '~'
        file_lines.append(f'  {mark} {path}')
    if file_lines:
        lines.append(f'Files ({len(file_lines)}):')
        lines.extend(file_lines)
    if mageml_changes:
        lines.append(f"MageML's code in the image: {mageml_changes} files changed.")
    return lines or ['No change.']

# The uv the image installs packages with when the export's own is unknown.
UV_VERSION = '0.11.29'
# The platforms an export's lock and image are made for.
TARGET_PLATFORMS = ('linux/amd64', 'linux/arm64')


def _uv() -> str:
    """The uv executable: on PATH, or the uv package's."""
    found = shutil.which('uv')
    if found:
        return found
    try:
        import uv  # type: ignore

        return uv.find_uv_bin()
    except Exception:
        raise ExportError([
            'Exporting Python blocks needs uv, which locks their packages: '
            'uv pip install uv, or see https://docs.astral.sh/uv/.'
        ])


def _uv_version(uv: str) -> str:
    result = subprocess.run([uv, '--version'], capture_output=True, text=True, timeout=60)
    match = re.search(r'(\d+\.\d+\.\d+)', result.stdout)
    return match.group(1) if match else ''


def _project_requirements(capture_: Capture, pinned: Set[str]) -> List[str]:
    """
    The project's requirements.txt, folded into the service's packages: each one pinned to
    the version that ran the blocks when it is installed, so nothing in the export floats.
    Lines pip understands but uv does not (options, -r) are reported.
    """
    path = capture_.project / 'requirements.txt'
    if not path.is_file():
        return []
    requirements = []
    for raw in path.read_text().splitlines():
        line = raw.split('#', 1)[0].strip()
        if not line:
            continue
        if line.startswith('-'):
            capture_.notes.append(
                f'requirements.txt: {line!r} is not exported; put the package in it instead.',
            )
            continue
        match = re.match(r'^([A-Za-z0-9][A-Za-z0-9_.\-]*)(\[[^\]]*\])?(.*)$', line)
        if not match:
            capture_.notes.append(f'requirements.txt: {line!r} is not a package; skipped.')
            continue
        name = match.group(1).lower().replace('_', '-')
        if name in pinned:
            continue
        rest = match.group(3).strip()
        if '==' in rest or rest.startswith('@'):
            requirements.append(line)
            continue
        try:
            version = importlib.metadata.version(name)
        except importlib.metadata.PackageNotFoundError:
            capture_.notes.append(
                f'requirements.txt: {name} is not installed where MageML runs; the lock '
                f'resolves {line!r} to its newest matching version.'
            )
            requirements.append(line)
            continue
        requirements.append(f'{name}{match.group(2) or ""}=={version}')
    return requirements


def _write_python_lock(capture_: Capture, out_dir: Path, dependencies: List[str]) -> None:
    """
    pyproject.toml with the service's packages, uv.lock for Linux on amd64 and arm64, and
    requirements.txt exported from the lock. Locking reads the package index (the one uv
    is set up with: UV_INDEX_URL and the UV_INDEX_* credentials stay in the environment and
    out of every file).
    """
    python = f'{sys.version_info.major}.{sys.version_info.minor}'
    if capture_.environment is not None:
        python = capture_.environment.python
    listed = ''.join(f'  {json.dumps(d)},\n' for d in sorted(set(dependencies)))
    (out_dir / 'pyproject.toml').write_text(
        '# The Python packages of the exported service, pinned to the versions of the MageML\n'
        '# environment that ran the blocks. uv.lock holds every package with its hashes.\n'
        '[project]\n'
        f'name = "mage-service-{_slug(capture_.name)}"\n'
        'version = "0"\n'
        f'requires-python = "=={python}.*"\n'
        f'dependencies = [\n{listed}]\n\n'
        '[tool.uv]\n'
        'package = false\n'
        '# The image runs on Linux, on amd64 or arm64.\n'
        'environments = ["sys_platform == \'linux\'"]\n'
    )
    uv = _uv()
    # MageML's own environment must not become the lock's target.
    env = {
        k: v for k, v in os.environ.items()
        if k not in ('UV_PROJECT_ENVIRONMENT', 'VIRTUAL_ENV')
    }
    # Its error is shown as text: no colors, which FORCE_COLOR turns on.
    env['NO_COLOR'] = '1'
    result = subprocess.run(
        [uv, 'lock', '--project', str(out_dir), '--python', python],
        capture_output=True, text=True, timeout=900, env=env,
    )
    if result.returncode != 0:
        raise ExportError([
            'Locking the service\'s Python packages failed (it reads the package index; '
            'offline, it cannot run). uv said:\n' + _without_secrets(result.stderr)[-3000:]
        ])
    exported = subprocess.run(
        [uv, 'export', '--project', str(out_dir), '--frozen', '--no-hashes', '--no-header',
         '--no-annotate',
         '--format', 'requirements-txt', '--output-file', str(out_dir / 'requirements.txt')],
        capture_output=True, text=True, timeout=300, env=env,
    )
    if exported.returncode != 0:
        raise ExportError(['Exporting requirements.txt from uv.lock failed: '
                           + _without_secrets(exported.stderr)[-2000:]])
    capture_.uv_version = _uv_version(uv)


def _without_secrets(text: str) -> str:
    """uv's message with credentials of index URLs blanked."""
    return re.sub(r'(https?://)[^/@\s:]+:[^/@\s]+@', r'\1***@', text)


def _slug(name: str) -> str:
    return re.sub(r'[^a-z0-9]+', '-', name.lower()).strip('-') or 'service'


def _git_commit(path: Path) -> Optional[str]:
    try:
        result = subprocess.run(
            ['git', '-C', str(path), 'rev-parse', 'HEAD'],
            capture_output=True, text=True, timeout=30,
        )
    except (OSError, subprocess.SubprocessError):
        return None
    commit = result.stdout.strip()
    return commit if result.returncode == 0 and re.fullmatch(r'[0-9a-f]{40}', commit) else None


def _write_manifest(capture_: Capture, out_dir: Path) -> None:
    """
    manifest.json: what the export holds, to review the change between two exports and to
    rebuild the same image: MageML's version, the Python and uv versions, the digests of
    the locks and of every file, the models, the project's commit, the platforms and the
    build command.
    """
    files = {}
    for path in sorted(out_dir.rglob('*')):
        relative = path.relative_to(out_dir)
        if not path.is_file() or relative.parts[0] in ('data', '.git') or \
                relative.name == 'manifest.json' or _kept_on_export(relative.parts[0]):
            continue
        files[relative.as_posix()] = _digest(path)
    locks = {
        name: files[name]
        for name in ('uv.lock', 'rust/Cargo.lock', 'r/rv.lock')
        if name in files
    }
    try:
        version = importlib.metadata.version('mage-ml')
    except importlib.metadata.PackageNotFoundError:
        version = None
    python = f'{sys.version_info.major}.{sys.version_info.minor}'
    if capture_.environment is not None:
        python = capture_.environment.python
    manifest = dict(
        name=capture_.name,
        exported_at=export_time(),
        mageml=dict(version=version, commit=_git_commit(Path(__file__).resolve().parent)),
        project=dict(name=capture_.project.name, commit=_git_commit(capture_.project)),
        python=python if capture_.needs_python else None,
        uv=capture_.uv_version if capture_.needs_python else None,
        platforms=capture_.platforms,
        build=f'docker buildx build --platform {",".join(capture_.platforms)} -t <image> .',
        locks=locks,
        models=capture_.manifest.get('models') or [],
        files=files,
    )
    (out_dir / 'manifest.json').write_text(json.dumps(manifest, indent=2) + '\n')


def _installed(distribution: str) -> bool:
    try:
        importlib.metadata.version(distribution)
        return True
    except importlib.metadata.PackageNotFoundError:
        return False


def _file_requirements(artifacts: Path) -> List[str]:
    """
    The reading package of a model logged as a plain file, such as catboost for model.cbm:
    MLflow records no requirements for it.
    """
    from mage_ai.pipeline_services.models import ARTIFACT_LOADERS

    requirements = []
    for path in sorted(artifacts.rglob('*')) if artifacts.is_dir() else []:
        module = ARTIFACT_LOADERS.get(path.suffix.lower(), (None, None))[1]
        if not module:
            continue
        try:
            dist = importlib.metadata.packages_distributions().get(module, [module])[0]
            requirements.append(f'{dist}=={importlib.metadata.version(dist)}')
        except (importlib.metadata.PackageNotFoundError, IndexError):
            requirements.append(module)
    return list(dict.fromkeys(requirements))


def _embed_models(capture_: Capture, out_dir: Path) -> List[str]:
    """Downloads each model with its metadata; returns requirements the image adds."""
    from mage_ai.pipeline_services import model_export

    capture_.manifest['models'] = []
    if not capture_.models:
        return []
    problems = []
    extra: Dict[str, str] = {}
    for name, uri in capture_.models:
        try:
            metadata = model_export.download(name, uri, out_dir / 'models' / name)
        except Exception as error:
            problems.append(
                f'Model {name} ({uri}) could not be downloaded and embedded: '
                f'{model_export.explain(error, uri)}'
            )
            continue
        entry = dict(
            name=name,
            uri=uri,
            path=f'models/{name}',
            sha256=metadata['sha256'],
            version=metadata.get('version'),
            run_id=metadata.get('run_id'),
            flavors=metadata.get('flavors') or [],
            size_bytes=metadata.get('size_bytes'),
        )
        capture_.manifest['models'].append(entry)
        if name in capture_.audits:
            (out_dir / 'models' / name / 'audit.json').write_text(
                json.dumps(capture_.audits[name], indent=2) + '\n')
            entry['audit'] = capture_.audits[name]
        shadow = capture_.challengers.get(name)
        if shadow:
            embedded = []
            for challenger in shadow['challengers']:
                label, challenger_uri = challenger['name'], challenger['uri']
                try:
                    found = model_export.download(
                        name, challenger_uri, out_dir / 'models' / name / 'challengers' / label,
                    )
                except Exception as error:
                    problems.append(
                        f'Challenger {label} of model {name} ({challenger_uri}) could not be '
                        f'downloaded and embedded: {model_export.explain(error, challenger_uri)}'
                    )
                    continue
                embedded.append(dict(name=label, uri=challenger_uri,
                                     version=found.get('version'), sha256=found['sha256']))
            (out_dir / 'models' / name / 'challengers.json').write_text(json.dumps(
                dict(sample=shadow['sample'], challengers=embedded), indent=2) + '\n')
            entry['challengers'] = embedded
            entry['shadow_sample'] = shadow['sample']
        requirements = metadata.get('requirements') or _file_requirements(
            out_dir / 'models' / name / 'artifacts')
        for requirement in requirements:
            match = re.match(r'^([A-Za-z0-9_.\-]+)', requirement)
            package = match.group(1).lower().replace('_', '-') if match else requirement
            if package == 'mlflow' and _installed('mlflow-skinny') and not _installed('mlflow'):
                # MLflow logs the full package; mlflow-skinny, which MageML runs with,
                # loads the same models. The full package's bounds (pyarrow<26) conflicted
                # with the blocks' packages, and the image would have held two MLflows.
                package = 'mlflow-skinny'
                requirement = f"mlflow-skinny=={importlib.metadata.version('mlflow-skinny')}"
            pinned = capture_.requirements.get(package)
            if pinned and requirement != f'{package}=={pinned}' and '==' in requirement:
                capture_.notes.append(
                    f'Model {name} was logged with {requirement}; the blocks use '
                    f'{package}=={pinned}, which the image keeps.'
                )
                continue
            if package not in capture_.requirements:
                extra[package] = requirement
        capture_.notes.append(
            f"Model {name}: version {metadata.get('version') or '-'}, run "
            f"{metadata.get('run_id') or '-'}, {metadata.get('size_bytes', 0):,} bytes."
        )
    if problems:
        raise ExportError(problems)
    # MLflow loads a model with an MLmodel file (pyfunc or its framework flavor); a model
    # logged as a plain file, such as model.cbm, loads without it.
    needs_mlflow = any(
        (out_dir / 'models' / name / 'artifacts' / 'MLmodel').is_file()
        for name, _ in capture_.models
    )
    if needs_mlflow and 'mlflow' not in extra and 'mlflow-skinny' not in capture_.requirements:
        for distribution in ('mlflow-skinny', 'mlflow'):
            try:
                extra.setdefault(
                    distribution,
                    f'{distribution}=={importlib.metadata.version(distribution)}',
                )
                break
            except importlib.metadata.PackageNotFoundError:
                continue
    return sorted(extra.values())


# Deployment files, rendered with the service's name: (template, destination).
# The arm64 entry of the image workflow's matrix, left out when the image is amd64 only.
ARM64_MATRIX_ENTRY = """          - platform: linux/arm64
            arch: arm64
            runner: arm
"""
DEPLOY_FILES = (
    ('tekton/pipeline.yaml', '.tekton/pipeline.yaml'),
    ('tekton/tasks.yaml', '.tekton/tasks.yaml'),
    ('tekton/listener.yaml', '.tekton/listener.yaml'),
    ('deploy/ibm/code-engine.sh', 'deploy/ibm/code-engine.sh'),
    ('deploy/ibm/README.md', 'deploy/ibm/README.md'),
    ('deploy/kubernetes.yaml', 'deploy/kubernetes.yaml'),
    ('ci/github-build-image.yml', '.github/workflows/build-image.yml'),
)


def _environment_comment(capture_: Capture) -> str:
    """
    The variables the container needs, as comment lines for the deploy files. The template's
    line is #$environment, so the template is valid YAML before it is filled in.
    """
    lines = []
    for variable in capture_.manifest.get('environment') or []:
        flags = [f for f, on in (('required', variable['required']),
                                 ('secret', variable['secret'])) if on]
        lines.append(f"   {variable['name']}{f'  ({", ".join(flags)})' if flags else ''}")
    return '\n#'.join(lines) or '   none: the blocks read no environment variable.'


def _write_deploy_files(capture_: Capture, out_dir: Path) -> None:
    environment = _environment_comment(capture_)
    for template, destination in DEPLOY_FILES:
        text = string.Template((TEMPLATES / template).read_text()).safe_substitute(
            environment=environment,
            name=capture_.name,
            project=capture_.project.name,
        )
        if template == 'ci/github-build-image.yml' and capture_.amd64_only:
            if ARM64_MATRIX_ENTRY not in text:
                raise ExportError([f'{template} has no arm64 entry to leave out.'])
            text = text.replace(ARM64_MATRIX_ENTRY, '')
        target = out_dir / destination
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(text)
        if target.suffix == '.sh':
            target.chmod(0o755)


def _copy_mage_python(target: Path) -> None:
    # Excluded folders are pruned, not walked: in a source checkout they hold the Rust target
    # and the frontend, half a million files.
    excluded = {p.as_posix() for p in MAGE_EXCLUDED_PATHS}
    for folder, directories, files in os.walk(MAGE_ROOT):
        relative_folder = Path(folder).relative_to(MAGE_ROOT)
        directories[:] = [
            d for d in directories
            if d not in MAGE_EXCLUDED_DIRS and (relative_folder / d).as_posix() not in excluded
        ]
        r_runner = relative_folder.is_relative_to(R_RUNNER)
        for name in files:
            if not r_runner and not name.endswith(MAGE_DATA_SUFFIXES):
                continue
            destination = target / relative_folder / name
            destination.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(Path(folder) / name, destination)


def _copy_tree(source: Path, target: Path, skip: Iterable[str]) -> None:
    skip = set(skip)

    def ignore(directory, names):
        return [n for n in names if n in skip]

    shutil.copytree(source, target, ignore=ignore, dirs_exist_ok=True)


# The one binary of a service's Rust blocks; MAGE_BLOCK names the block it runs.
RUST_BUNDLE = 'mage-blocks'


def _rust_environments_used(capture_: Capture) -> List[Optional[str]]:
    """The Rust environments of the exported crates: None (the default) first."""
    used = {capture_.rust_environments.get(crate) for _, crate in capture_.rust_blocks}
    return sorted(used, key=lambda e: (e is not None, e or ''))


def _rust_folder(environment: Optional[str]) -> str:
    """Where an environment's workspace goes in the export (and the image's build stage)."""
    return 'rust' if not environment else f'rust_environments/{environment}'


def _copy_rust_workspace(capture_: Capture, target: Path,
                         environment: Optional[str] = None) -> bool:
    """Copies an environment's workspace with its blocks and bundle; returns whether its
    Cargo.lock lets the image build with --locked."""
    from mage_ai.data_preparation.models.block.rust import workspace as ws

    root = ws.workspace_root(str(capture_.project), environment)
    target.mkdir(parents=True, exist_ok=True)
    for name in ('Cargo.toml', 'Cargo.lock', 'rust-toolchain.toml'):
        if (root / name).is_file():
            shutil.copy2(root / name, target / name)
    _copy_tree(root / '.mage' / 'sdk', target / '.mage' / 'sdk', ['target'])
    crates = list(dict.fromkeys(
        crate for _, crate in capture_.rust_blocks
        if capture_.rust_environments.get(crate) == environment
    ))
    for crate in crates:
        _copy_tree(root / '.mage' / 'blocks' / crate, target / '.mage' / 'blocks' / crate,
                   ['target'])
        _block_library(target / '.mage' / 'blocks' / crate)
    _write_bundle(target, [c for c in crates if c not in capture_.rust_stream_crates],
                  [c for c in crates if c in capture_.rust_stream_crates],
                  name=_bundle_name(environment))
    return _sync_cargo_lock(capture_, target)


def _block_library(directory: Path) -> None:
    """
    Turns a block's crate into a library whose mage_run runs the block, for the bundle.
    The block's code stays the crate's root, as in Mage, so its items and imports mean
    the same; only the generated main becomes a public function.
    """
    from mage_ai.data_preparation.models.block.rust import source as block_source

    src = directory / 'src'
    main = (src / 'main.rs').read_text()
    generated = (src / block_source.MAIN_FILE).read_text()
    call = re.search(r'fn main\(\) \{\s*mage::main\((.*)\);\s*\}\s*$', generated, re.S)
    stream = re.search(
        r'fn main\(\) \{\s*mage::serve_stream\(vec!\[\("block", '
        r'\|\| (mage::stream_block\(.*\))\)\]\);\s*\}\s*$',
        generated, re.S,
    )
    if call is not None:
        arguments = call.group(1)
        (src / 'mage_lib.rs').write_text(
            f'{block_source.GENERATED_MARKER}\n'
            f'pub fn mage_run() -> ! {{\n    mage::main({arguments});\n}}\n\n'
            '/// The block for a chain of blocks run in one process (mage::run_chain).\n'
            f'pub fn mage_block() -> mage::ChainBlock {{\n    mage::chain_block({arguments})\n}}\n'
        )
    elif stream is not None:
        (src / 'mage_lib.rs').write_text(
            f'{block_source.GENERATED_MARKER}\n'
            '/// The stream block, for the program that serves a stream (mage::serve_stream).\n'
            f'pub fn mage_stream_block() -> mage::StreamBlock {{\n    {stream.group(1)}\n}}\n'
        )
    else:
        raise ExportError([f'{directory.name}: its generated main is not the expected one.'])
    (src / 'lib.rs').write_text(
        main.replace(f'include!("{block_source.MAIN_FILE}");', 'include!("mage_lib.rs");'),
    )
    (src / 'main.rs').unlink()
    (src / block_source.MAIN_FILE).unlink()
    manifest = directory / 'Cargo.toml'
    text = manifest.read_text()
    binary = re.compile(r'\[\[bin\]\]\nname = "[^"]+"\npath = "src/main.rs"\n')
    if not binary.search(text):
        raise ExportError([f'{directory.name}: its Cargo.toml has no block binary to replace.'])
    manifest.write_text(binary.sub('[lib]\npath = "src/lib.rs"\n', text, count=1))


def _write_bundle(workspace: Path, crates: List[str], stream_crates: List[str] = (),
                  name: str = RUST_BUNDLE) -> None:
    """
    One binary for all the Rust blocks: each block's binary held a copy of Polars (about
    75 MB), and after a few minutes idle macOS and Linux load each from disk again. Stream
    transformers (`stream_crates`) run in it with MAGE_STREAM=1, as one resident program.
    """
    bundle = workspace / '.mage' / 'bundle'
    (bundle / 'src').mkdir(parents=True, exist_ok=True)
    dependencies = 'mage-block = { workspace = true }\n' + ''.join(
        f'{crate} = {{ path = "../blocks/{crate}" }}\n' for crate in [*crates, *stream_crates]
    )
    (bundle / 'Cargo.toml').write_text(
        '# Generated by mage export service: the Rust blocks of the service in one binary.\n'
        f'[package]\nname = "{name}"\nversion = "0.0.0"\nedition = "2024"\n'
        f'publish = false\n\n[[bin]]\nname = "{name}"\npath = "src/main.rs"\n\n'
        f'[dependencies]\n{dependencies}'
    )
    arms = ''.join(f'        "{crate}" => {crate}::mage_run(),\n' for crate in crates)
    entries = ''.join(f'            ("{crate}", {crate}::mage_block),\n' for crate in crates)
    streams = ''.join(
        f'            ("{crate}", {crate}::mage_stream_block),\n' for crate in stream_crates
    )
    (bundle / 'src' / 'main.rs').write_text(
        '// Generated by mage export service. MAGE_BLOCK names the block, MAGE_CHAIN=1 runs\n'
        '// the chain of blocks job.json lists in this process, MAGE_STREAM=1 serves the\n'
        '// stream blocks stream.json lists, and MAGE_RESIDENT=1 serves the jobs of many runs\n'
        '// read from stdin; the job directory is the first argument, as for a block\'s own\n'
        '// binary.\n'
        'fn main() {\n'
        '    if std::env::var("MAGE_RESIDENT").is_ok_and(|v| v == "1") {\n'
        '        mage::serve_jobs(vec![\n'
        f'{entries}'
        '        ]);\n'
        '    }\n'
        '    if std::env::var("MAGE_STREAM").is_ok_and(|v| v == "1") {\n'
        '        mage::serve_stream(vec![\n'
        f'{streams}'
        '        ]);\n'
        '    }\n'
        '    if std::env::var("MAGE_CHAIN").is_ok_and(|v| v == "1") {\n'
        '        mage::run_chain(vec![\n'
        f'{entries}'
        '        ]);\n'
        '    }\n'
        '    let block = std::env::var("MAGE_BLOCK").unwrap_or_default();\n'
        '    match block.as_str() {\n'
        f'{arms}'
        '        other => {\n'
        '            eprintln!("This service has no Rust block {other:?} (MAGE_BLOCK).");\n'
        '            std::process::exit(2);\n'
        '        }\n'
        '    }\n'
        '}\n'
    )
    manifest = workspace / 'Cargo.toml'
    text = manifest.read_text()
    members = re.search(r'members\s*=\s*\[([^\]]*)\]', text)
    if members is None:
        raise ExportError([f'{manifest} has no workspace members.'])
    if '.mage/bundle' not in members.group(1):
        listed = members.group(1).rstrip().rstrip(',')
        text = (text[:members.start(1)] + f'{listed}, ".mage/bundle"' + text[members.end(1):])
        manifest.write_text(text)


def _sync_cargo_lock(capture_: Capture, workspace: Path) -> bool:
    """
    Brings the copied Cargo.lock in line with the exported crates: Mage builds blocks
    without --locked, so a project's lock can lag behind its Cargo.toml, and the export
    leaves out the crates of other pipelines. Locked versions are kept. Returns whether
    the image can build with --locked.
    """
    from mage_ai.data_preparation.models.block.rust.build import RustBuildError, _cargo

    lock = workspace / 'Cargo.lock'
    before = lock.read_bytes() if lock.is_file() else None
    try:
        cargo = _cargo()
    except RustBuildError:
        capture_.notes.append(
            'Cargo is not installed here, so Cargo.lock was not checked; the image resolves '
            'crate versions when it builds.'
        )
        return False
    error = ''
    for offline in (['--offline'], []):
        try:
            result = subprocess.run(
                [cargo, 'metadata', '--format-version', '1', *offline],
                capture_output=True, cwd=workspace, text=True, timeout=600,
            )
        except subprocess.TimeoutExpired:
            error = 'cargo metadata timed out'
            continue
        if result.returncode == 0:
            break
        error = (result.stderr.strip().splitlines() or ['cargo metadata failed'])[-1]
    else:
        capture_.notes.append(
            f'Cargo.lock could not be updated ({error}); the image resolves crate versions '
            'when it builds.'
        )
        return False
    if before is not None and lock.read_bytes() != before:
        capture_.notes.append(
            'Cargo.lock was updated for the exported crates; locked versions were kept.'
        )
    return lock.is_file()


def _copy_service_source(target: Path) -> None:
    if not (SERVICE_SOURCE / 'Cargo.toml').is_file():
        raise ExportError([
            f'The pipeline service source is missing from {SERVICE_SOURCE}; this Mage '
            'installation cannot export services.'
        ])
    _copy_tree(SERVICE_SOURCE, target, ['target', '.git'])


def _rust_version() -> str:
    toolchain = SERVICE_SOURCE / 'rust-toolchain.toml'
    if not toolchain.exists():
        return '1.98.0'
    match = re.search(r'channel\s*=\s*"([^"]+)"', toolchain.read_text())
    return match.group(1) if match else '1.98.0'


RV_VERSION = '0.20.0'
# The key CRAN's Debian page names for its repositories (Johannes Ranke's, new on
# 2026-11-19; the old one no longer verifies them).
CRAN_KEY_URL = (
    'https://keyserver.ubuntu.com/pks/lookup?op=get'
    '&search=0xBA4EE5DE858FFFA7CFD8563908FC7B745769E9E4'
)
RV_URL = (
    'https://github.com/A2-ai/rv/releases/download/v${RV_VERSION}/'
    'rv-v${RV_VERSION}-$(uname -m)-unknown-linux-gnu.tar.gz'
)
# Loads Mage's R runner without Mage's Block (as the worker does) and installs mageml.
R_PREPARE = (
    "import importlib, importlib.util, os, sys, types; "
    "d = os.path.join(os.path.dirname(importlib.util.find_spec('mage_ai').origin), "
    "'data_preparation', 'models', 'block', 'r'); "
    "p = types.ModuleType('mage_service_r'); p.__path__ = [d]; sys.modules['mage_service_r'] = p; "
    "rt = importlib.import_module('mage_service_r.runtime'); "
    "print(rt.prepare(rt.r_config()))"
)


def _r_environment_steps(capture_: Capture) -> str:
    """The Dockerfile steps that install each R environment's packages as its rv.lock pins
    them: the default in /srv/mage-service/r, named ones where block_environments finds them
    in the project (ADR-0040)."""
    steps = []
    if capture_.r_project is not None:
        steps.append(
            'ENV MAGE_R_PROJECT_DIR=/srv/mage-service/r\n'
            "# The R packages of the project's R environment, as rv.lock pins them.\n"
            'COPY r /srv/mage-service/r\n'
            'RUN --mount=type=cache,target=/root/.cache/rv cd /srv/mage-service/r && rv sync\n'
        )
    project = capture_.project.name
    for name in sorted(capture_.r_environments):
        target = f'/srv/mage-service/{project}/r_environments/{name}'
        steps.append(
            f'# The packages of R environment {name}, as its rv.lock pins them.\n'
            f'COPY r_environments/{name} {target}\n'
            f'RUN --mount=type=cache,target=/root/.cache/rv cd {target} && rv sync\n'
        )
    return ''.join(steps)


def _r_prepare(capture_: Capture) -> str:
    """Installs mageml and checks each R environment the blocks use, at build time."""
    if not capture_.r_environments:
        return R_PREPARE
    environments = ([None] if capture_.r_project is not None else []) + sorted(
        capture_.r_environments)
    project = f'/srv/mage-service/{capture_.project.name}'
    return R_PREPARE.replace(
        "print(rt.prepare(rt.r_config()))",
        f"[print(rt.prepare(rt.r_config('{project}', e))) for e in {environments!r}]",
    )


def _uses_sdk_feature(capture_: Capture, feature: str) -> bool:
    """
    Whether the Cargo.toml of a Rust environment the blocks use, or the crate of a Rust
    block whose code uses the feature's module, turns on a feature of MageML's crate.
    """
    import tomllib

    from mage_ai.data_preparation.models.block.rust import workspace as ws

    manifests = []
    for environment in [None, *sorted(set(capture_.rust_environments.values()))]:
        rust = ws.workspace_root(str(capture_.project), environment)
        manifests += [rust / 'Cargo.toml',
                      *sorted((rust / '.mage' / 'blocks').glob('*/Cargo.toml'))]
    for path in manifests:
        try:
            manifest = tomllib.loads(path.read_text(encoding='utf-8'))
        except (OSError, tomllib.TOMLDecodeError):
            continue
        dependencies = (manifest.get('workspace') or {}).get('dependencies') or \
            manifest.get('dependencies') or {}
        block = dependencies.get('mage-block')
        if isinstance(block, dict) and feature in (block.get('features') or []):
            return True
    return False


# Where the image keeps the Pythons uv installs for workers on another Python than its own.
WORKER_PYTHONS_DIR = '/opt/mage-python'


def _worker_installs(capture_: Capture, uv_version: str) -> str:
    """The image's extra Python workers: each a virtual environment built from its uv.lock,
    on the image's Python or, for a worker on another one, on that Python from uv."""
    steps = []
    image_python = _image_python(capture_)
    entries = [(alias, worker.python, None) for alias, worker in capture_.extra_workers.items()]
    entries += [(name, merged['python'], merged['members'])
                for name, merged in capture_.merged_workers.items()]
    for alias, python, members in sorted(entries, key=lambda e: e[0]):
        if python == image_python:
            venv = ('    UV_PYTHON_DOWNLOADS=never uv venv .venv --python /usr/local/bin/python3 '
                    '&& \\\n')
        else:
            # From python-build-standalone, or UV_PYTHON_INSTALL_MIRROR in the uv-env
            # secret for a build without the internet.
            venv = (f'    export UV_PYTHON_INSTALL_DIR={WORKER_PYTHONS_DIR} && \\\n'
                    f'    uv python install {python} && \\\n'
                    f'    UV_PYTHON_DOWNLOADS=never uv venv .venv --python {python} '
                    '&& \\\n')
        if members:
            title = (f'# Python workers {", ".join(members)}: the same package versions, one '
                     'environment, from their resolved versions.\n')
            install = ('    uv pip sync --python .venv/bin/python --no-cache --compile-bytecode '
                       'requirements.txt && \\\n')
        else:
            title = f'# Python worker {alias}: the blocks that select it run in this environment.\n'
            install = ('    uv sync --locked --no-dev --no-install-project --no-cache \\\n'
                       '      --compile-bytecode && \\\n')
        steps.append(
            title
            + f'COPY workers/{alias}/ {SERVICE_DIR}/workers/{alias}/\n'
            'RUN --mount=type=secret,id=uv-env,required=false \\\n'
            f'    pip install uv=={uv_version} && \\\n'
            f'    cd {SERVICE_DIR}/workers/{alias} && \\\n'
            '    if [ -f /run/secrets/uv-env ]; then \\\n'
            '      set -a; . /run/secrets/uv-env; set +a; fi && \\\n'
            f'{venv}'
            + install
            + '    pip uninstall -y uv\n'
        )
    return ''.join(steps)


def _dockerfile(capture_: Capture) -> str:
    project = capture_.project.name
    uv_version = capture_.uv_version or UV_VERSION
    rust = _rust_version()
    python_version = f'{sys.version_info.major}.{sys.version_info.minor}'
    if capture_.environment is not None:
        python_version = capture_.environment.python
    # ONNX Runtime's static library needs GCC 14's C++ library, which Debian has from trixie
    # on: the Rust programs build on trixie and run on it.
    onnx = _uses_sdk_feature(capture_, 'onnx')
    build_base = 'trixie' if onnx else 'bookworm'
    rust_blocks = ''
    copy_blocks = ''
    if capture_.rust_blocks:
        locked = '--locked ' if capture_.rust_locked else ''
        # ONNX Runtime is C++: linking it needs the C++ standard library of g++.
        cxx = (
            'RUN apt-get update && apt-get install -y --no-install-recommends g++ && \\\n'
            '    rm -rf /var/lib/apt/lists/*\n'
        ) if onnx else ''
        builds = []
        for environment in _rust_environments_used(capture_):
            folder = _rust_folder(environment)
            bundle = _bundle_name(environment)
            # Each service and environment has its own: the blocks crate has the same path
            # in every export.
            blocks_cache = f'{bundle}-{capture_.name}-{build_base}-$TARGETARCH'
            builds.append(
                f'COPY {folder} ./{folder}\n'
                'RUN --mount=type=cache,target=/usr/local/cargo/registry \\\n'
                f'    --mount=type=cache,id={blocks_cache},target=/build/{folder}/target \\\n'
                f'    cargo build --release {locked}--manifest-path {folder}/Cargo.toml '
                f'-p {bundle} && \\\n'
                f'    mkdir -p /out/bin && cp {folder}/target/release/{bundle} /out/bin/{bundle}\n'
            )
        what = 'one binary that runs any of them' if len(builds) == 1 \
            else 'one binary per Rust environment (ADR-0040)'
        rust_blocks = f'''
# The Rust blocks, compiled once here into {what}.
{cxx}{''.join(builds)}'''
        copy_blocks = 'COPY --from=build --chown=mage:mage /out/bin ./bin\n'
    r_install = ''
    r_prepare = ''
    if capture_.needs_r:
        folders = ([capture_.r_project] if capture_.r_project is not None else []) + [
            folder for _, folder in sorted(capture_.r_environments.items())
        ]
        names = list(dict.fromkeys(n for f in folders for n in r_system_packages(f)))
        system_packages = ''.join(f' \\\n      {name}' for name in names)
        # As in Mage's image: R 4.6 from CRAN's Debian repository and rv, which installs
        # the packages rv.lock pins (binaries where Posit has them, else from source).
        r_install = f'''
ARG RV_VERSION={RV_VERSION}
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates curl && \\
    install -d /etc/apt/keyrings && curl -fsSL \\
      '{CRAN_KEY_URL}' \\
      -o /etc/apt/keyrings/cran_debian.asc && \\
    printf '%s\\n' 'Types: deb' 'URIs: https://cloud.r-project.org/bin/linux/debian/' \\
      'Suites: trixie-cran46/' 'Components:' \\
      'Signed-By: /etc/apt/keyrings/cran_debian.asc' \\
      > /etc/apt/sources.list.d/cran.sources && \\
    apt-get update && \\
    apt-get install -y --no-install-recommends r-base-core r-recommended r-base-dev \\
      cmake libcurl4-openssl-dev libfontconfig1-dev libfreetype6-dev libfribidi-dev \\
      libharfbuzz-dev libicu-dev libjpeg-dev libmariadb-dev libpng-dev libpq-dev \\
      libssl-dev libtiff-dev libuv1-dev libwebp-dev libxml2-dev make xz-utils \\
      zlib1g-dev{system_packages} && \\
    curl -fsSL "{RV_URL}" \\
      | tar -xz -C /usr/local/bin rv && \\
    rm -rf /var/lib/apt/lists/*
ENV LIBARROW_MINIMAL=false \\
    MAGE_R_CACHE_DIR=/srv/mage-service/r-cache \\
    MAGE_R_SYNC=check
{_r_environment_steps(capture_)}'''
        # Mage's mageml package, installed now: the image's files are read-only at run time.
        prepare = _r_prepare(capture_)
        r_prepare = f'''RUN PYTHONPATH=/srv/mage-service/python python3 -c "{prepare}" && \\
    chown -R mage:mage /srv/mage-service/r-cache
# The R library was synced and checked above; nothing changes it at run time. rv still
# reads its cache directory, which must be writable: /tmp is, also on Kubernetes.
ENV MAGE_R_SYNC=off \\
    XDG_CACHE_HOME=/tmp/mage-service-cache
'''
    if capture_.needs_python:
        base = 'trixie' if capture_.needs_r or onnx else 'bookworm'
        db2_guard = ''
        if capture_.needs_db2_client:
            db2_guard = (
                '# IBM builds its Db2 client (ibm_db) for linux/amd64 only.\n'
                'ARG TARGETARCH\n'
                'RUN if [ "$TARGETARCH" != "amd64" ]; then \\\n'
                '      echo "IBM\'s Db2 client is for linux/amd64 only; build with --platform '
                'linux/amd64" >&2; \\\n'
                '      exit 1; fi\n'
            )
        runtime = f'''FROM python:{python_version}-slim-{base}
ENV PYTHONDONTWRITEBYTECODE=1 \\
    PYTHONUNBUFFERED=1 \\
    PIP_NO_CACHE_DIR=1 \\
    PIP_DISABLE_PIP_VERSION_CHECK=1
{db2_guard}# The packages of uv.lock, each checked against its hash, into the image's Python. A
# private index's credentials come in as a build secret, a file of UV_INDEX_* lines that
# no layer keeps: docker build --secret id=uv-env,src=uv.env .
COPY pyproject.toml uv.lock /tmp/service-python/
RUN --mount=type=secret,id=uv-env,required=false \\
    pip install uv=={uv_version} && \\
    cd /tmp/service-python && \\
    if [ -f /run/secrets/uv-env ]; then set -a; . /run/secrets/uv-env; set +a; fi && \\
    UV_PROJECT_ENVIRONMENT=/usr/local uv sync --locked --no-dev --no-install-project \\
      --no-cache --compile-bytecode && \\
    pip uninstall -y uv && rm -rf /tmp/service-python
{_worker_installs(capture_, uv_version)}{r_install}'''
        python_env = (
            ' \\\n    PYTHONPATH=/srv/mage-service/python'
            ' \\\n    MAGE_SERVICE_PYTHON=python3'
        )
        copy_python = 'COPY --chown=mage:mage python ./python\n'
    else:
        runtime = f'FROM debian:{build_base}-slim\n'
        python_env = ''
        copy_python = ''
    # jemalloc: about 30% less memory than the system allocator at the same throughput; its
    # build needs make, which the Kafka step installs too.
    engine_features = ' --features ' + ','.join(
        f'mage-service/{feature}' for feature in [*capture_.engine_features, 'jemalloc']
    )
    kafka_build = ''
    if capture_.needs_kafka:
        # librdkafka builds with CMake, OpenSSL from source (make, perl), and includes curl's
        # header (I-40). All of it links statically: the runtime image needs nothing more.
        kafka_build = (
            '# The Kafka connector builds librdkafka and OpenSSL from source.\n'
            'RUN apt-get update && apt-get install -y --no-install-recommends cmake g++ make \\\n'
            '      perl libcurl4-openssl-dev && \\\n'
            '    rm -rf /var/lib/apt/lists/*\n'
        )
    else:
        kafka_build = (
            '# jemalloc, the engine\'s allocator, builds with make.\n'
            'RUN apt-get update && apt-get install -y --no-install-recommends make && \\\n'
            '    rm -rf /var/lib/apt/lists/*\n'
        )
    ibm_mq_stage = ''
    copy_ibm_mq = ''
    ibm_mq_env = ''
    if capture_.needs_ibm_mq:
        ibm_mq_stage = f'''
# IBM's redistributable MQ client, for the IBM MQ connector, which loads it at run time. IBM
# publishes it for linux/amd64 only: build with --platform linux/amd64.
FROM debian:{build_base}-slim AS ibm-mq
ARG TARGETARCH
RUN if [ "$TARGETARCH" != "amd64" ]; then \\
      echo "IBM MQ's client is for linux/amd64 only; build with --platform linux/amd64" >&2; \\
      exit 1; fi && \\
    apt-get update && apt-get install -y --no-install-recommends ca-certificates curl && \\
    curl -fsSL --retry 5 --retry-all-errors --retry-delay 10 \\
      -o /tmp/mq.tar.gz {IBM_MQ_CLIENT_URL} && \\
    echo "{IBM_MQ_CLIENT_SHA256}  /tmp/mq.tar.gz" | sha256sum -c - && \\
    mkdir -p /opt/mqm && tar -xzf /tmp/mq.tar.gz -C /opt/mqm && \\
    cd /opt/mqm && rm -rf bin inc java lap lib samp swidtag && \\
    find msg -mindepth 1 -maxdepth 1 ! -name en_US -exec rm -rf {{}} + && \\
    rm -f lib64/*.a lib64/*.dll lib64/libimq*
'''
        copy_ibm_mq = 'COPY --from=ibm-mq /opt/mqm /opt/mqm\n'
        # The client writes its error logs under its data path; the root file system may be
        # read-only, /tmp is writable.
        ibm_mq_env = (
            ' \\\n    MAGE_SERVICE_MQ_LIBRARY=/opt/mqm/lib64/libmqm_r.so'
            ' \\\n    LD_LIBRARY_PATH=/opt/mqm/lib64'
            ' \\\n    MQ_OVERRIDE_DATA_PATH=/tmp/mage-mq'
        )
    if capture_.models:
        copy_models = 'COPY --chown=mage:mage models ./models\n'
        models_env = ' \\\n    MAGE_SERVICE_MODELS_DIR=/srv/mage-service/models'
    else:
        copy_models = ''
        models_env = ''
    return f'''# syntax=docker/dockerfile:1.7
# {capture_.name}: pipelines exported from the Mage project {project}.
# docker build -t {capture_.name} .

FROM rust:{rust}-slim-{build_base} AS build
# Cargo's target folder is cached for each Debian release and CPU: a binary from another
# release can need a newer glibc, and the amd64 and arm64 builds run at the same time.
ARG TARGETARCH
WORKDIR /build
{kafka_build}COPY build/mage_service ./mage_service
RUN --mount=type=cache,target=/usr/local/cargo/registry \\
    --mount=type=cache,id=mage-service-{build_base}-$TARGETARCH,target=/build/mage_service/target \\
    cargo build --release --locked --manifest-path mage_service/Cargo.toml \\
      -p mage-service -p mage-console{engine_features} && \\
    mkdir -p /out && \\
    cp mage_service/target/release/mage-service mage_service/target/release/mage-console /out/
{rust_blocks}{ibm_mq_stage}
{runtime}RUN groupadd --system --gid 10001 mage && \\
    useradd --system --uid 10001 --gid mage --home-dir /srv/mage-service --no-create-home mage && \\
    mkdir -p /srv/mage-service /var/lib/mage-service && \\
    chown mage:mage /var/lib/mage-service
WORKDIR /srv/mage-service
COPY --from=build /out/mage-service /out/mage-console /usr/local/bin/
{copy_ibm_mq}{copy_python}{copy_blocks}{copy_models}COPY --chown=mage:mage {project} ./{project}
COPY --chown=mage:mage service.json ./service.json
{r_prepare}
ENV MAGE_SERVICE_DIR=/srv/mage-service \\
    MAGE_SERVICE_DATA=/var/lib/mage-service \\
    MAGE_SERVICE_HOST=0.0.0.0 \\
    MAGE_SERVICE_PORT=8080{models_env}{python_env}{ibm_mq_env}
USER mage
VOLUME /var/lib/mage-service
EXPOSE 8080
HEALTHCHECK --interval=15s --timeout=5s --start-period=20s --retries=3 \\
    CMD ["mage-service", "health"]
RUN mage-service validate
ENTRYPOINT ["mage-service"]
CMD ["serve"]
'''


def _compose(capture_: Capture) -> str:
    return f'''# docker compose up --build
services:
  {capture_.name}:
    build: .
    # IMAGE=registry/name:tag docker compose up -d runs a built version; see the README.
    image: ${{IMAGE:-{capture_.name}:latest}}
    ports:
      - "127.0.0.1:${{PORT:-8080}}:8080"
    environment:
      # Every API call needs this token. compose stops when it is not set (in .env or the
      # shell): a default would be a token everyone knows.
      MAGE_SERVICE_TOKEN: ${{MAGE_SERVICE_TOKEN:?Set MAGE_SERVICE_TOKEN in .env or the shell}}
      # on: this service runs the active time triggers. Keep it off while Mage runs them.
      MAGE_SERVICE_SCHEDULES: ${{MAGE_SERVICE_SCHEDULES:-off}}
    env_file:
      - path: .env
        required: false
    volumes:
      - data:/var/lib/mage-service
    read_only: true
    tmpfs:
      - /tmp
    stop_grace_period: 75s
    restart: unless-stopped
volumes:
  data:
'''


AFTER_RUN_WORDS = {'completed': 'completes', 'failed': 'fails', 'any': 'ends'}


def describe_trigger(trigger: Dict) -> str:
    """How a trigger starts runs, for people: its schedule, the run it follows, or the API."""
    if trigger['kind'] == 'after_run':
        ending = AFTER_RUN_WORDS.get(trigger.get('after_status') or 'completed', 'completes')
        return f"after {trigger['after_pipeline']} {ending}"
    return trigger.get('schedule') or 'api'


def _readme(capture_: Capture) -> str:
    pipelines = capture_.manifest['pipelines']
    first = pipelines[0]['uuid']
    rows = '\n'.join(
        f"| `{p['uuid']}` | {len(p['blocks'])} | "
        + (', '.join(
            f"{t['name']} ({describe_trigger(t)}{'' if t['active'] else ', inactive'})"
            for t in p['triggers']
        ) or 'API only')
        + ' |'
        for p in pipelines
    )
    variables = capture_.manifest.get('environment') or []
    if variables:
        header = '| Variable | Required | Secret | Read in |\n| --- | --- | --- | --- |\n'
        environment = header + '\n'.join(
            f"| `{v['name']}` | {'yes' if v['required'] else 'no'} | "
            f"{'yes' if v['secret'] else 'no'} | {', '.join(v['used_by'])} |"
            for v in variables
        )
    else:
        environment = 'The exported code reads no environment variables.'
    models = capture_.manifest.get('models') or []
    if models:
        models_text = '| Model | MLflow URI | Version | Flavors |\n| --- | --- | --- | --- |\n' + \
            '\n'.join(
                f"| `{m['name']}` | `{m['uri']}` | {m.get('version') or '-'} | "
                f"{', '.join(m.get('flavors') or []) or '-'} |"
                for m in models
            )
    else:
        models_text = 'This service embeds no models.'
    template = string.Template((TEMPLATES / 'README.md').read_text())
    return template.safe_substitute(
        environment=environment,
        models=models_text,
        name=capture_.name,
        project=capture_.project.name,
        exported_at=capture_.manifest['service']['exported_at'],
        rows=rows,
        first=first,
        platforms=','.join(capture_.platforms),
    )


def _env_example(capture_: Capture) -> str:
    lines = [
        '# Copy to .env and fill in; never commit .env. compose.yaml and `docker run',
        '# --env-file .env` read it.',
        'MAGE_SERVICE_TOKEN=',
    ]
    for variable in capture_.manifest.get('environment') or []:
        notes = []
        if variable['required']:
            notes.append('required')
        if variable['secret']:
            notes.append('secret')
        notes.append('read in ' + ', '.join(variable['used_by']))
        lines.append(f"# {'; '.join(notes)}")
        lines.append(f"{variable['name']}=")
    return '\n'.join(lines) + '\n'


def report(capture_: Capture) -> str:
    lines = [f'Service {capture_.name}, from project {capture_.project.name}', '']
    for pipeline in capture_.manifest['pipelines']:
        lines.append(f"{pipeline['uuid']}: {len(pipeline['blocks'])} blocks, "
                     f"at most {pipeline['max_concurrent_runs']} run(s) at once")
        for block in pipeline['blocks']:
            # Window blocks are computed by the engine and have no retries.
            retry = (block.get('retry') or {}).get('retries')
            extra = f", {retry} retries" if retry else ''
            if block.get('conditions'):
                extra += f", runs when {' and '.join(block['conditions'])} hold"
            lines.append(f"  {block['language']:<6} {block['type']:<13} {block['uuid']}{extra}")
        for trigger in pipeline['triggers']:
            how = describe_trigger(trigger) if trigger['kind'] == 'after_run' else (
                trigger.get('schedule') or ''
            )
            lines.append(f"  trigger {trigger['name']}: {trigger['kind']} "
                         f"{how}{'' if trigger['active'] else ' (inactive)'}")
        lines.append('')
    files = sorted(str(p.relative_to(capture_.project)) for p in capture_.files)
    lines.append(f'Project files ({len(files)}):')
    lines.extend(f'  {f}' for f in files)
    variables = capture_.manifest.get('environment') or []
    if variables:
        lines.append('')
        lines.append(f'Environment variables ({len(variables)}; give them to the container):')
        for v in variables:
            flags = ', '.join(
                flag for flag, on in (('required', v['required']), ('secret', v['secret'])) if on
            )
            lines.append(f"  {v['name']}{f' ({flags})' if flags else ''}")
    if capture_.requirements:
        lines.append('')
        lines.append(f'Python packages ({len(capture_.requirements)}):')
        lines.extend(f'  {n}=={v}' for n, v in capture_.requirements.items())
    if capture_.notes:
        lines.append('')
        lines.append('Notes:')
        lines.extend(f'  - {note}' for note in capture_.notes)
    return '\n'.join(lines) + '\n'


def native_platform(docker: str) -> Optional[str]:
    """The platform docker's daemon builds for natively, such as linux/amd64; None unknown."""
    try:
        found = subprocess.run(
            [docker, 'version', '--format', '{{.Server.Os}}/{{.Server.Arch}}'],
            capture_output=True, text=True, timeout=10,
        )
    except (OSError, subprocess.TimeoutExpired):
        return None
    platform = found.stdout.strip()
    return platform if found.returncode == 0 and '/' in platform else None


def build_commands(
    out_dir: Path,
    tag: str,
    platforms: Optional[List[str]] = None,
    push: bool = False,
) -> List[List[str]]:
    """
    The docker commands that build the image and push it when asked. This machine's platform,
    named or not, builds with docker build, then docker push, as the app shows: docker's own network
    reaches a registry on localhost, which a docker-container buildx builder does not. Other
    platforms build with docker buildx; several need push, since Docker keeps one platform of
    an image locally.
    """
    docker = shutil.which('docker')
    if not docker:
        raise ExportError(['docker is not installed; build the image with the Dockerfile.'])
    platforms = [p.strip() for p in (platforms or []) if p and p.strip()]
    if len(platforms) == 1 and platforms[0] == native_platform(docker):
        # The daemon's own platform needs neither buildx nor its builder.
        platforms_args = ['--platform', platforms[0]]
        platforms = []
    else:
        platforms_args = []
    if not platforms:
        commands = [[docker, 'build', *platforms_args, '-t', tag, str(out_dir)]]
        if push:
            commands.append([docker, 'push', tag])
        return commands
    if len(platforms) > 1 and not push:
        raise ExportError([
            'Several platforms need --push: Docker keeps one platform of an image locally. '
            'Push to a registry, or build one platform.'
        ])
    command = [docker, 'buildx', 'build', '--tag', tag, '--platform', ','.join(platforms)]
    command += ['--push' if push else '--load', str(out_dir)]
    return [command]


def build_image(
    out_dir: Path,
    tag: str,
    platforms: Optional[List[str]] = None,
    push: bool = False,
    on_line=None,
) -> None:
    """Builds, and pushes when asked, printing docker's output or passing each line on."""
    import collections

    for command in build_commands(out_dir, tag, platforms=platforms, push=push):
        # The last lines, to say why a build failed; every line is printed or passed on.
        tail = collections.deque(maxlen=400)
        process = subprocess.Popen(
            command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, bufsize=1,
        )
        for line in process.stdout:
            line = line.rstrip('\n')
            tail.append(line)
            if on_line is None:
                print(line, flush=True)
            else:
                on_line(line)
        code = process.wait()
        if code != 0:
            what = 'docker buildx build' if command[1] == 'buildx' else f'docker {command[1]}'
            raise ExportError([
                f'{what} failed with exit code {code}. '
                + explain_build_failure(list(tail), command, tag)
            ])


# The parts of an exported image, in the order they are shown, and the steps of the
# Dockerfile (_dockerfile) that make each one, matched in docker history's CreatedBy.
IMAGE_PARTS = (
    ('python', 'Python packages', ('UV_PROJECT_ENVIRONMENT=/usr/local', '/tmp/service-python',
                                   'pip install --requirement /tmp/requirements.txt',
                                   'requirements.txt /tmp/')),
    ('r', 'R and its packages', ('r-base-core', 'rv sync', 'COPY r /srv/mage-service/r',
                                 '/srv/mage-service/r-cache')),
    ('runtime', 'MageML runtime', ('/out/mage-service', 'python ./python')),
    ('rust_blocks', 'Rust blocks', ('/out/bin ./bin',)),
    ('ibm_mq', 'IBM MQ client', ('/opt/mqm',)),
    ('models', 'Models', ('models ./models',)),
)
# The first step _dockerfile adds to the base image: every layer before it is the base's.
_OWN_FIRST_STEPS = ('PYTHONDONTWRITEBYTECODE=1', 'groupadd --system --gid 10001 mage')
_WORKER_STEP = re.compile(rf'{SERVICE_DIR}/workers/([^/\s]+)|COPY workers/([^/\s]+)/')


def _image_part(created_by: str, project: str) -> Tuple[str, str]:
    """The part of the image a layer belongs to, as (key, label), from the step that made it."""
    worker = _WORKER_STEP.search(created_by)
    if worker:
        alias = worker.group(1) or worker.group(2)
        members = alias.split('.')
        label = (f'Worker {alias}' if len(members) == 1
                 else f'Workers {", ".join(members)}')
        return f'worker:{alias}', label
    for key, label, needles in IMAGE_PARTS:
        if any(needle in created_by for needle in needles):
            return key, label
    if f'{project} ./{project}' in created_by or 'service.json ./service.json' in created_by:
        return 'project', 'Project code'
    return 'base', 'Base image'


def image_parts(history: List[Tuple[int, str]], dockerfile: str) -> List[Dict]:
    """
    An image's size by part, from its layers (docker history, newest first, as (bytes,
    CreatedBy)) and the Dockerfile that built it. Layers before the Dockerfile's own first step
    are the base image's; parts without bytes are left out.
    """
    froms = [line.split()[1] for line in dockerfile.splitlines()
             if line.startswith('FROM ') and ' AS ' not in line.upper()]
    base = froms[-1] if froms else None
    project = next((line.split()[2] for line in dockerfile.splitlines()
                    if line.startswith('COPY --chown=mage:mage ') and line.split()[2] not in (
                        'python', 'models', 'service.json') and '--from' not in line), '')
    sizes: Dict[str, int] = {}
    labels: Dict[str, str] = {}
    own = False
    for size, created_by in reversed(history):
        own = own or any(step in created_by for step in _OWN_FIRST_STEPS)
        key, label = _image_part(created_by, project) if own else ('base', 'Base image')
        if key == 'base' and base:
            label = f'Base image ({base})'
        sizes[key] = sizes.get(key, 0) + max(int(size), 0)
        labels[key] = label
    order = ['base', 'python'] + sorted(k for k in sizes if k.startswith('worker:')) + [
        key for key, _, _ in IMAGE_PARTS if key != 'python'] + ['project']
    return [dict(key=key, label=labels[key], bytes=sizes[key])
            for key in order if sizes.get(key)]


def measure_image(tag: str, out_dir: Path) -> Optional[Dict]:
    """
    What a built image weighs, in all and by part (image_parts), from docker history. None
    when docker does not have the image, as after a build for several platforms that only
    pushed it.
    """
    docker = shutil.which('docker')
    dockerfile = out_dir / 'Dockerfile'
    if not docker or not dockerfile.is_file():
        return None
    try:
        found = subprocess.run(
            [docker, 'history', '--no-trunc', '--human=false', '--format',
             '{{.Size}}\t{{.CreatedBy}}', tag],
            capture_output=True, text=True, timeout=30,
        )
        inspected = subprocess.run(
            [docker, 'image', 'inspect', '--format', '{{.Id}} {{.Os}}/{{.Architecture}}', tag],
            capture_output=True, text=True, timeout=30,
        )
    except (OSError, subprocess.TimeoutExpired):
        return None
    if found.returncode != 0 or inspected.returncode != 0:
        return None
    history = []
    for line in found.stdout.splitlines():
        size, _, created_by = line.partition('\t')
        if size.strip().isdigit():
            history.append((int(size), created_by))
    parts = image_parts(history, dockerfile.read_text())
    image_id, _, platform = inspected.stdout.strip().partition(' ')
    return dict(
        bytes=sum(p['bytes'] for p in parts),
        id=image_id,
        image=tag,
        parts=parts,
        platform=platform or None,
    )


def describe_image_size(size: Dict, previous: Optional[Dict] = None) -> List[str]:
    """An image's size by part as lines for a terminal, with the change since the build before."""
    def megabytes(value: int) -> str:
        return f'{value / 1e6:,.0f} MB' if value >= 1e6 else f'{value / 1e3:,.0f} kB'

    def change(value: int, before: Optional[int]) -> str:
        if before is None or abs(value - before) < 1e6:
            return ''
        return f'  ({"+" if value > before else "-"}{megabytes(abs(value - before))})'

    earlier = {p['key']: p['bytes'] for p in (previous or {}).get('parts') or []}
    width = max(len(p['label']) for p in size['parts']) if size['parts'] else 0
    lines = [f"Image {size['image']}: {megabytes(size['bytes'])}"
             + change(size['bytes'], (previous or {}).get('bytes'))]
    for part in size['parts']:
        lines.append(f"  {part['label']:<{width}}  {megabytes(part['bytes']):>9}"
                     + change(part['bytes'], earlier.get(part['key'], 0 if previous else None)))
    return lines


# What docker prints when a build or push fails for a common reason, and what to do.
BUILD_FAILURES = (
    (('cannot connect to the docker daemon', 'is the docker daemon running',
      'docker desktop is not running', 'error during connect'),
     'Docker is not running on this machine: start Docker Desktop, Rancher Desktop or the '
     'docker service, then build again.'),
    (('no space left on device',),
     'Docker ran out of disk space. Free some with `docker builder prune` and `docker image '
     'prune`, or give Docker\'s disk more room.'),
    (('multiple platforms feature is currently not supported',
      'multi-platform build is not supported for the docker driver'),
     'This buildx builder builds one platform at a time. Create one that builds several: '
     '`docker buildx create --use --driver docker-container`.'),
    (('exec format error',),
     'A step ran for another processor without emulation. Install QEMU for Docker: '
     '`docker run --privileged --rm tonistiigi/binfmt --install all`.'),
    # Before the push: a base image that cannot be pulled also says unauthorized.
    (('failed to resolve source metadata', 'pull access denied', 'manifest unknown'),
     'Docker could not pull a base image. Check the network, or log in if the base image is in '
     'a private registry.'),
    (('denied: requested access to the resource is denied', 'unauthorized:',
      'authentication required', 'insufficient_scope', 'access forbidden', '401 unauthorized',
      '403 forbidden'),
     'The registry refused the push. Log in to {registry} on this machine (`docker login '
     '{registry}`) with an account that may push {image}; the image name must include the '
     'registry and your namespace, such as icr.io/<namespace>/<name>:<tag>.'),
    (('connection refused', 'no such host', 'i/o timeout', 'dial tcp'),
     'Docker could not reach {registry}. Check the address and the network; a local registry '
     'must be running, such as `docker run -d -p 5000:5000 registry:2` for localhost:5000.'),
)


def explain_build_failure(lines: List[str], command: List[str], tag: str) -> str:
    """Why a docker build or push failed and what to do, from the lines it printed."""
    text = '\n'.join(lines).lower()
    first = tag.split('/')[0]
    registry = first if '/' in tag and ('.' in first or ':' in first or
                                        first == 'localhost') else 'docker.io'
    for needles, advice in BUILD_FAILURES:
        if any(needle in text for needle in needles):
            return advice.format(image=tag, registry=registry)
    pushing = command[1] == 'push' or '--push' in command
    return ('The lines above say why. ' + ('If the push failed, check that this machine is '
            f'logged in to {registry} (`docker login {registry}`).' if pushing else ''))

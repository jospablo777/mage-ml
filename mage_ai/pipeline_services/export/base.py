"""
What every part of the export shares: the capture of a project, its errors, paths and
constants, and small helpers.
"""
import hashlib
import importlib.metadata
import json
import os
import re
import sys
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Set, Tuple

SCHEMA_VERSION = 2
MAGE_ROOT = Path(__file__).resolve().parents[2]
REPO_ROOT = MAGE_ROOT.parent
# The service's Rust workspace ships inside the package, as the Rust block SDK does.
SERVICE_SOURCE = Path(__file__).resolve().parents[1] / 'service'
TEMPLATES = Path(__file__).resolve().parents[1] / 'templates'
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


# The engine's Singer connectors behind a cargo feature (crates/service/src/singer.rs); the
# others (postgresql, api, amplitude) are always in.
SINGER_FEATURES = {
    'amazon_s3': 'object-store', 'azure_blob_storage': 'object-store',
    'google_cloud_storage': 'object-store', 'clickhouse': 'clickhouse',
    'delta_lake_azure': 'delta', 'delta_lake_s3': 'delta', 'elasticsearch': 'search',
    'opensearch': 'search', 'kafka': 'kafka', 'mongodb': 'mongodb', 'mssql': 'mssql',
    'mysql': 'mysql', 'trino': 'trino', 'dynamodb': 'dynamodb', 'sftp': 'sftp',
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
    # A run on this machine (a trigger's or the editor's stream on the engine), not an image:
    # secrets written in a stream block's settings and files it names are allowed; their
    # values go to the engine's environment (local_env), never into the manifest.
    local: bool = False
    local_env: Dict[str, str] = field(default_factory=dict)
    # The `env` maps of the project and its pipelines, for the image (or local_env).
    variables: Dict[str, str] = field(default_factory=dict)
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
    def integration_connectors(self) -> List[Tuple[str, Dict]]:
        """Each data integration pipeline's source and destination: (role, connector)."""
        return [
            (role, p['integration'][role])
            for p in self.manifest['pipelines'] if p.get('integration')
            for role in ('source', 'destination')
        ]

    @property
    def integration_transformers(self) -> List[Dict]:
        """Each data integration pipeline's Python transformers."""
        return [
            transformer
            for p in self.manifest['pipelines'] if p.get('integration')
            for transformer in p['integration'].get('transformers') or []
        ]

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
        features.update(
            SINGER_FEATURES[c['name']] for _, c in self.integration_connectors
            if c.get('runtime', 'engine') == 'engine' and c['name'] in SINGER_FEATURES
        )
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
        # Stream sinks the engine has no connector for run MageML's sink classes there too.
        return bool(self.integration_transformers) or any(
            c.get('runtime') == 'python' for _, c in self.integration_connectors
        ) or any(
            b['language'] in ('python', 'r')
            for p in self.manifest['pipelines'] for b in p['blocks']
        ) or any(b['language'] == 'sql' for b in _batch_blocks(self.manifest)) or any(
            connector.get('kind') == 'python'
            for p in self.manifest['pipelines'] if p.get('stream')
            for connector in [*(p['stream'].get('sinks') or []),
                              (p['stream'].get('errors') or {}).get('dead_letter') or {},
                              p['stream'].get('source') or {}]
        )


def _digest(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def service_name(name: Optional[str], pipelines: List[str]) -> str:
    raw = name or (pipelines[0] if len(pipelines) == 1 else 'pipelines')
    slug = re.sub(r'[^a-z0-9-]+', '-', raw.lower()).strip('-')
    return slug or 'pipelines'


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


# Where the image keeps the virtual environments of extra Python workers: workers/<alias>/
# in the service directory, beside the worker's pyproject.toml and uv.lock, so an export
# runs with the engine outside a container too (uv sync in that folder).
SERVICE_DIR = '/srv/mage-service'


def _mage_version() -> str:
    try:
        return importlib.metadata.version('mage-ml')
    except importlib.metadata.PackageNotFoundError:
        return 'unknown'


# Engine features (cargo) by manifest kind, for the connectors that are optional.
ENGINE_FEATURES = {
    'kafka': 'kafka', 'rabbitmq': 'rabbitmq', 'ibm_mq': 'ibm-mq',
    'object_storage': 'object-store', 'postgres': 'postgres', 'clickhouse': 'clickhouse',
    'nats': 'nats', 'mongodb': 'mongodb', 'sqs': 'sqs',
    'pubsub': 'pubsub', 'activemq': 'activemq', 'search': 'search', 'influxdb': 'influxdb',
    'iceberg': 'iceberg', 'delta': 'delta', 'mysql': 'mysql', 'kinesis': 'kinesis',
    'mssql': 'mssql',
}


def _literal(value) -> bool:
    """A setting written as a value, not as a reference to the environment."""
    return value not in (None, '') and not (isinstance(value, dict) and '$parts' in value)


def _batch_blocks(manifest: Dict):
    """The blocks of the manifest's pipelines that are not streams."""
    for pipeline in manifest.get('pipelines') or []:
        if not pipeline.get('stream'):
            yield from pipeline['blocks']


def _json_safe(value):
    return json.loads(json.dumps(value, default=str))


# The R of service images (CRAN's Debian repository, trixie-cran46).
IMAGE_R_VERSION = '4.6'


def _r_version_of(folder: Path) -> Optional[str]:
    import tomllib

    try:
        project = (
            tomllib.loads((folder / 'rproject.toml').read_text(encoding='utf-8')).get('project')
            or {}
        )
    except (OSError, tomllib.TOMLDecodeError):
        return None
    version = str(project.get('r_version') or '').strip()
    return version or None


def _bundle_name(environment: Optional[str]) -> str:
    """The binary of a Rust environment's blocks: mage-blocks, or mage-blocks-<name>."""
    return RUST_BUNDLE if not environment else f'{RUST_BUNDLE}-{environment}'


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


# The uv the image installs packages with when the export's own is unknown.
UV_VERSION = '0.11.29'
# The platforms an export's lock and image are made for.
TARGET_PLATFORMS = ('linux/amd64', 'linux/arm64')


def _slug(name: str) -> str:
    return re.sub(r'[^a-z0-9]+', '-', name.lower()).strip('-') or 'service'


# The one binary of a service's Rust blocks; MAGE_BLOCK names the block it runs.
RUST_BUNDLE = 'mage-blocks'


def _rust_folder(environment: Optional[str]) -> str:
    """Where an environment's workspace goes in the export (and the image's build stage)."""
    return 'rust' if not environment else f'rust_environments/{environment}'


# Where the image keeps the Pythons uv installs for workers on another Python than its own.
WORKER_PYTHONS_DIR = '/opt/mage-python'

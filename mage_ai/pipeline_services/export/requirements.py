"""
The Python packages a service needs: what the blocks import, the installed versions that ran
them, and where each file comes from.
"""
import csv
import importlib.metadata
import json
import os
import re
import subprocess
import sys
import textwrap
import threading
from typing import Any, Dict, List, Set, Tuple

from .base import (
    BASE_PACKAGES,
    EXCLUDED_DISTRIBUTIONS,
    Capture,
    ExportError,
    _batch_blocks,
)
from .settings import _imported_names, _imports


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
    named: Set[Tuple[str, str]] = set()
    for path in capture_.files:
        if path.suffix == '.py':
            modules.update(_imports(path))
            named.update(_imported_names(path))
    project_name = capture_.project.name
    local_tops = {p.name for p in capture_.project.iterdir()} | {project_name}

    def installed(module: str) -> bool:
        top = module.split('.')[0]
        return top not in local_tops and top not in sys.stdlib_module_names

    candidates = sorted(m for m in modules if installed(m))
    named = sorted(n for n in named if installed(n[0]))
    # Batch blocks pass tables as Arrow and the worker reads them with pandas; stream blocks
    # pass JSON messages, so a stream-only service gets them only when its blocks import them.
    batch = any(not p.get('stream') and not p.get('integration')
                for p in capture_.manifest['pipelines'])
    if batch:
        candidates += ['pyarrow', 'pandas']
    # A data integration pipeline's transformers run in pandas, through MageML's runner.
    if capture_.integration_transformers:
        candidates += ['pandas', 'mage_integrations.transformers.records']
    # Data integration connectors run as their Python programs (runtime python).
    for role, connector in capture_.integration_connectors:
        if connector.get('runtime') == 'python':
            candidates.append(f'mage_integrations.{role}s.{connector["name"]}')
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
        names, named = json.loads(sys.argv[1])
        preloaded = set(sys.modules)
        failed = []
        for name in names:
            try:
                importlib.import_module(name)
            except Exception as error:
                failed.append([name, f"{type(error).__name__}: {error}"])
        # `from module import name` as Python runs it: the module's attribute, else its
        # submodule. A name that is neither is the block's own error, not a package's.
        for module, name in named:
            full = f"{module}.{name}"
            if module not in sys.modules:
                continue
            try:
                if not hasattr(sys.modules[module], name):
                    importlib.import_module(full)
            except Exception as error:
                if getattr(error, "name", None) != full:
                    failed.append([full, f"{type(error).__name__}: {error}"])
            if full in sys.modules:
                names.append(full)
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
        [sys.executable, '-c', script, json.dumps([candidates, named])],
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


def _kept_on_export(name: str) -> bool:
    """
    Files of the user in an export folder: the filled-in environment, a private index's
    credentials for the build (uv.env), local data, and the git repository when the folder
    is kept as one, so exporting again shows as a diff.
    """
    return name in ('data', '.git', 'uv.env') or (
        (name == '.env' or name.startswith('.env.')) and name != '.env.example'
    )

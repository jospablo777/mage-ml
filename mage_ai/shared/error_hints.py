"""
Error messages that say what failed and what to do about it.

A block's exception keeps its type; MageML adds notes to it (PEP 678), which Python prints
after the error message in the notebook, in run logs and in the CLI.
"""
import errno
import functools
import importlib.util
import linecache
import os
import re
import shlex
import shutil
import sys
from typing import Dict, List, Optional

# Modules whose package has another name on PyPI.
PACKAGE_NAMES = {
    'bs4': 'beautifulsoup4',
    'cv2': 'opencv-python',
    'dateutil': 'python-dateutil',
    'dotenv': 'python-dotenv',
    'google.cloud.bigquery': 'google-cloud-bigquery',
    'jwt': 'pyjwt',
    'MySQLdb': 'mysqlclient',
    'PIL': 'pillow',
    'psycopg2': 'psycopg2-binary',
    'skimage': 'scikit-image',
    'sklearn': 'scikit-learn',
    'yaml': 'pyyaml',
    # Libraries of MageML's extras whose import name is not their package's.
    'azure.eventhub': 'azure-eventhub',
    'azure.identity': 'azure-identity',
    'azure.keyvault.secrets': 'azure-keyvault-secrets',
    'azure.storage.blob': 'azure-storage-blob',
    'google.cloud.aiplatform': 'google-cloud-aiplatform',
    'google.cloud.pubsub': 'google-cloud-pubsub',
    'google.cloud.storage': 'google-cloud-storage',
    'googleapiclient': 'google-api-python-client',
    'kafka': 'kafka-python',
    'mysql.connector': 'mysql-connector-python',
    'nats': 'nats-py',
    'opensearchpy': 'opensearch-py',
    'snowflake.connector': 'snowflake-connector-python',
    'stomp': 'stomp.py',
}

_ANNOTATED = '_mage_annotated'


def package_for(module: str) -> str:
    parts = module.split('.')
    # The longest known prefix: snowflake.connector.pandas_tools is snowflake.connector's.
    for end in range(len(parts), 0, -1):
        name = '.'.join(parts[:end])
        if name in PACKAGE_NAMES:
            return PACKAGE_NAMES[name]
    return parts[0].replace('_', '-')


def _normalized(name: str) -> str:
    return name.lower().replace('_', '-').replace('.', '-')


@functools.lru_cache(maxsize=None)
def _extras_by_package() -> Dict[str, List[str]]:
    """MageML's extras that install each package, smallest extra first, `all` left out."""
    from importlib.metadata import PackageNotFoundError, requires

    try:
        requirements = requires('mage-ml') or []
    except PackageNotFoundError:
        return {}
    by_package: Dict[str, set] = {}
    sizes: Dict[str, int] = {}
    for requirement in requirements:
        found = re.match(r'\s*([A-Za-z0-9_.\-]+).*;.*extra\s*==\s*["\']([^"\']+)["\']',
                         requirement)
        if not found:
            continue
        package, extra = found.groups()
        sizes[extra] = sizes.get(extra, 0) + 1
        if _normalized(package) == 'mage-ml' or extra == 'all':
            continue
        by_package.setdefault(_normalized(package), set()).add(extra)
    return {
        package: sorted(extras, key=lambda e: (e != package, sizes.get(e, 0), e))
        for package, extras in by_package.items()
    }


def mageml_extra(package: str) -> Optional[str]:
    """The extra of MageML that installs the package (duckdb: duckdb), or None."""
    extras = _extras_by_package().get(_normalized(package))
    return extras[0] if extras else None


def _module_location(name: str) -> Optional[str]:
    """Where Python finds the top-level module name: its file or folder, or None."""
    module = sys.modules.get(name)
    origin = getattr(module, '__file__', None)
    if origin is None:
        try:
            spec = importlib.util.find_spec(name)
        except (ImportError, ValueError):
            return None
        if spec is None:
            return None
        origin = spec.origin if spec.has_location else None
        if origin is None and spec.submodule_search_locations:
            origin = next(iter(spec.submodule_search_locations), None)
    if origin is None:
        return None
    return os.path.dirname(origin) if os.path.basename(origin) == '__init__.py' else origin


def _inside(path: str, folder: str) -> bool:
    path, folder = os.path.realpath(path), os.path.realpath(folder)
    return path == folder or path.startswith(folder + os.sep)


def _project_path(repo_path: Optional[str]) -> Optional[str]:
    if repo_path:
        return repo_path
    try:
        from mage_ai.settings.repo import get_repo_path

        return get_repo_path()
    except Exception:
        return None


def _missing_submodule_hint(name: str, repo_path: Optional[str]) -> Optional[str]:
    """
    The hint for a.b missing while a is found: installing a package named a would not help.
    A project named like another module, such as test, json or email, is the usual cause.
    """
    top = name.split('.')[0]
    location = _module_location(top)
    if location is None:
        return None
    project = _project_path(repo_path)
    if project and top == os.path.basename(os.path.normpath(project)):
        if _inside(location, project):
            return f'The project has no module {name}. Check the file and folder names.'
        return (
            f'The project folder {top} has the name of the module at {location}, which '
            f'Python finds first, so {name} is looked up there. Rename the project folder, '
            f'and the imports that start with {top}., to a name no installed module has.'
        )
    if project and _project_entry(project, top):
        # The project's own folder or file of that name is what the import means; another
        # module of the name only hides it (_project_module_hint says so).
        return None
    return (
        f'{top} is installed but has no module {name}. Check the module name, and the '
        f'installed version with `uv pip show {package_for(top)}`.'
    )


def _project_entry(project: str, top: str) -> Optional[str]:
    """The project's folder or module named top, if it has one."""
    for candidate in (os.path.join(project, top), os.path.join(project, f'{top}.py')):
        if os.path.exists(candidate):
            return candidate
    return None


def _project_module_hint(name: str, repo_path: Optional[str]) -> Optional[str]:
    """
    The hint for a missing module that is a folder or file of the project: Python looks for
    it on its import path, where the project folder is not. Installing a package with that
    name from PyPI would install someone else's code under it.
    """
    project = _project_path(repo_path)
    if not project:
        return None
    top = name.split('.')[0]
    candidate = _project_entry(project, top)
    if candidate is None:
        return None
    project_name = os.path.basename(os.path.normpath(project))
    kind = 'folder' if os.path.isdir(candidate) else 'module'
    other = _module_location(top)
    found = (f' Python found another module named {top} first, at {other}.'
             if other and not _inside(other, project) else '')
    return (
        f'{top} is a {kind} in the project ({candidate}), but the project folder is not on '
        f"Python's import path, so `import {name}` does not find it.{found} Import it through "
        f'the project\'s name (`from {project_name}.{name} import ...`), or make the shared '
        'code a package installed in the environment (a pyproject.toml and `uv pip install -e '
        f'.`). Do not install a package named {package_for(name)} from PyPI: it is not this '
        'code.'
    )


def _project_name_hint(name: str, repo_path: Optional[str]) -> Optional[str]:
    """The hint for the project's own name missing: no package of that name is meant."""
    project = _project_path(repo_path)
    if not project:
        return None
    project = os.path.realpath(project)
    top = name.split('.')[0]
    if top != os.path.basename(project) or _module_location(top) is not None:
        return None
    return (
        f'{top} is this project, and the folder it is in ({os.path.dirname(project)}) is not '
        "on Python's import path, so its modules are not found by the project's name. "
        'MageML puts it there where it runs blocks; a program of your own has to do it (for '
        f'example with PYTHONPATH). Do not install a package named {package_for(name)} from '
        'PyPI: it is not this code.'
    )


def _data_folder(repo_path: Optional[str]) -> Optional[str]:
    """The folder block outputs go to, or None when it cannot be found."""
    try:
        from mage_ai.settings.repo import get_variables_dir

        return get_variables_dir(repo_path=repo_path) if repo_path else get_variables_dir()
    except Exception:
        return None


def _free_space(path: Optional[str]) -> str:
    """
    ', N MB free' for the disk of path or of its folder, or ''. No folder further up: it may
    be on another disk.
    """
    for candidate in (path, os.path.dirname(path or '')):
        if candidate and os.path.exists(candidate):
            try:
                return f', {shutil.disk_usage(candidate).free // (1 << 20)} MB free'
            except OSError:
                return ''
    return ''


def hint_for(error: BaseException, repo_path: Optional[str] = None) -> Optional[str]:
    """What to do about a common error, or None when there is nothing useful to add."""
    if isinstance(error, ModuleNotFoundError) and error.name:
        if error.name.split('.')[0] == 'mage_ai':
            return None
        if '.' in error.name:
            hint = _missing_submodule_hint(error.name, repo_path)
            if hint:
                return hint
        hint = (_project_module_hint(error.name, repo_path)
                or _project_name_hint(error.name, repo_path))
        if hint:
            return hint
        package = package_for(error.name)
        extra = mageml_extra(package)
        if extra:
            return _extra_hint(package, extra)
        return (
            f'{package} is not installed in the Python environment MageML runs in '
            f'({sys.executable}). If {package} is the PyPI package you mean (check the name: '
            'installing a package runs its code), install it with `uv pip install --python '
            f'{shlex.quote(sys.executable)} {package}` and add it to the project\'s '
            'requirements.txt, so deployments get it too.'
        )
    if isinstance(error, ImportError) and 'cannot import name' in str(error):
        module = error.name or 'the package'
        return (
            f'The installed version of {module} may not have this name. Check it with '
            f'`uv pip show {package_for(module)}` and pin the version the code expects in '
            'requirements.txt.'
        )
    if isinstance(error, OSError) and error.errno == errno.ENOSPC:
        # A failed write names no file: the folder the outputs go to is named instead (L-281).
        where = error.filename or _data_folder(repo_path)
        free = _free_space(where)
        return (
            f'The disk is full{f" ({where}{free})" if where else ""}. Block outputs '
            'are stored under MAGE_DATA_DIR; free space there, or keep fewer outputs with '
            'variables_retention_period in the project\'s metadata.yaml and '
            '`mage clean-cached-variables` (`--older-than 7d` without a retention period).'
        )
    if isinstance(error, MemoryError):
        return (
            'The block ran out of memory. Read fewer columns or rows, process the data in '
            'chunks, use Polars or a Rust block for large tables, or give MageML more memory.'
        )
    if isinstance(error, FileNotFoundError) and error.filename and not os.path.isabs(
        str(error.filename),
    ):
        return (
            f'Relative paths start from the directory MageML runs in ({os.getcwd()}), not the '
            'project. Build paths from the project: '
            'os.path.join(get_repo_path(), ...) with '
            '`from mage_ai.settings.repo import get_repo_path`.'
        )
    if isinstance(error, ConnectionRefusedError) or (
        type(error).__name__ == 'OperationalError'
        and any(text in str(error).lower() for text in (
            'could not connect', 'connection refused', 'could not translate host',
            "can't connect", 'timeout expired',
        ))
    ):
        return (
            'MageML could not reach the server. Check the host, port and credentials in the '
            'io_config.yaml profile the block uses, and that the server is running and '
            'reachable from where MageML runs.'
        )
    return None


def _extra_hint(package: str, extra: str) -> str:
    from importlib.metadata import PackageNotFoundError, version

    try:
        pinned = f'=={version("mage-ml")}'
    except PackageNotFoundError:
        pinned = ''
    requirement = shlex.quote(f'mage-ml[{extra}]{pinned}')
    return (
        f'{package} comes with MageML\'s "{extra}" extra, which is not installed in the Python '
        f'environment MageML runs in ({sys.executable}). Install it with `uv pip install '
        f'--python {shlex.quote(sys.executable)} {requirement}` (the same MageML version, '
        f'with the extra), and declare mage-ml[{extra}] where MageML is installed from '
        '(pyproject.toml, requirements.txt or the Dockerfile), so deployments have it too. '
        'The Workers page shows how MageML is installed here.'
    )


def _attribute(block, name: str):
    """
    A block's attribute, or None when reading it fails. A dbt block whose file_path raised
    replaced its own error with a TypeError from this note.
    """
    try:
        return getattr(block, name, None)
    except Exception:
        return None


def annotate_block_error(error: BaseException, block) -> BaseException:
    """Notes on a block's exception: which block failed and, when known, what to do."""
    if getattr(error, _ANNOTATED, False) or not hasattr(error, 'add_note'):
        return error
    try:
        setattr(error, _ANNOTATED, True)
    except (AttributeError, TypeError):
        return error
    where = _attribute(block, 'uuid')
    path = _attribute(block, 'file_path')
    repo_path = _attribute(block, 'repo_path')
    if path and repo_path:
        try:
            path = os.path.relpath(path, repo_path)
        except ValueError:
            pass
    if where:
        error.add_note(f'Block {where}{f" ({path})" if path else ""} failed.')
    hint = hint_for(error, repo_path)
    if hint:
        error.add_note(hint)
    return error


def compile_source(code: str, filename: str):
    """
    Compiles code under its file name, so tracebacks name the block's file and show its
    lines. The source goes into linecache: the code run may differ from the saved file.
    """
    linecache.cache[filename] = (len(code), None, code.splitlines(True), filename)
    return compile(code, filename, 'exec')


def describe_exit(code: int, process: str = 'the process') -> str:
    """How a child process ended, in words: signals name their usual cause."""
    import signal

    number = -code if code < 0 else code - 128 if 128 < code < 160 else None
    if number == signal.SIGKILL:
        return (
            f'{process} was killed (SIGKILL), most often by the system when it runs out of '
            'memory'
        )
    if number == signal.SIGSEGV:
        return f'{process} crashed in native code (segmentation fault)'
    if number in (signal.SIGTERM, signal.SIGINT):
        return f'{process} was stopped ({signal.Signals(number).name})'
    if number is not None and code < 0:
        try:
            name = signal.Signals(number).name
        except ValueError:
            name = f'signal {number}'
        return f'{process} was stopped by {name}'
    return f'{process} exited with code {code}'


def r_hint(message: str) -> Optional[str]:
    """What to do about a common R error, or None."""
    import re

    missing = re.search(r"there is no package called [‘'\"]([A-Za-z][\w.]*)[’'\"]", message or '')
    if missing:
        package = missing.group(1)
        return (
            f'{package} is not in the project\'s R environment. Add it with `rv add {package}` '
            'in the project\'s r folder, which installs it and pins it in rv.lock.'
        )
    return None

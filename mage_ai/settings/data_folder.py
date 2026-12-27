"""
A project's folder among those of the data folder (~/.mage_data/<project>): its database, runs
and outputs. It has the name of the project's folder, so two projects named alike, or two
clones of one repository, wrote into the same one and saw each other's runs (F-44).

The first project to use a folder writes its path in it (OWNER). Another project of that name
gets <name>-<digest of its path>, while the first one exists; a project that moved keeps its
folder. rust/mageml_cli/src/project.rs finds the same folder, and never writes.
"""
import logging
import os
from typing import Optional

OWNER = '.project_path'
# The exact folder, for a copy of the project that shares its data (mage reproduce, reports,
# a second checkout).
PROJECT_DATA_DIR = 'MAGE_PROJECT_DATA_DIR'

logger = logging.getLogger(__name__)
_found = {}


def path_digest(path: str) -> str:
    """FNV-1a of the path, 8 hexadecimal digits: the Rust CLI computes it without a crate."""
    value = 0xcbf29ce484222325
    for byte in path.encode('utf-8', 'surrogateescape'):
        value = ((value ^ byte) * 0x100000001b3) & 0xffffffffffffffff
    return f'{value:016x}'[:8]


def owner_of(folder: str) -> Optional[str]:
    try:
        with open(os.path.join(folder, OWNER), encoding='utf-8') as file:
            return file.read().strip() or None
    except OSError:
        return None


def _claim(folder: str, project: str) -> None:
    """Written whole or not at all: two processes that start together write the same."""
    staging = os.path.join(folder, f'{OWNER}.{os.getpid()}')
    try:
        with open(staging, 'w', encoding='utf-8') as file:
            file.write(f'{project}\n')
        os.replace(staging, os.path.join(folder, OWNER))
    except OSError:
        # A data folder that only allows reading works as before.
        pass


def _same(first: str, second: str) -> bool:
    try:
        return first == second or os.path.samefile(first, second)
    except OSError:
        return False


def own_data_folder(root: str, name: str, project: str) -> str:
    """The project's folder in `root`, made and claimed."""
    project = os.path.realpath(project)
    key = (root, name, project)
    if key not in _found:
        _found[key] = _choose(root, name, project)
    os.makedirs(_found[key], exist_ok=True)
    return _found[key]


def _choose(root: str, name: str, project: str) -> str:
    folder = os.path.join(root, name)
    apart = f'{folder}-{path_digest(project)}'
    if os.path.isdir(apart):
        return apart
    owner = owner_of(folder)
    if owner is not None and _same(owner, project):
        return folder
    if owner is not None and os.path.isfile(os.path.join(owner, 'metadata.yaml')):
        logger.warning(
            'Project %s has the name of %s, whose data is in %s; its own runs and outputs go to '
            '%s. To share one folder, set %s to it.', project, owner, folder, apart,
            PROJECT_DATA_DIR,
        )
        folder = apart
    if os.path.isfile(os.path.join(project, 'metadata.yaml')):
        try:
            os.makedirs(folder, exist_ok=True)
        except OSError:
            return folder
        _claim(folder, project)
    return folder

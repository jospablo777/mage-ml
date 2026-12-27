import logging
import os
import shutil
from contextlib import contextmanager
from pathlib import Path
from typing import Dict, Optional

from jinja2 import Template

from mage_ai.settings.constants import PROJECT_METADATA_FILENAME, REPO_PATH_ENV_VAR
from mage_ai.settings.data_folder import (
    OWNER,
    PROJECT_DATA_DIR,
    own_data_folder,
    owner_of,
)
from mage_ai.settings.mlflow_address import use_project_tracking_uri
from mage_ai.settings.platform.constants import set_project_platform_activated_flag
from mage_ai.settings.platform.utils import project_platform_activated
from mage_ai.settings.utils import base_repo_dirname, base_repo_path
from mage_ai.shared.environments import is_test
from mage_ai.shared.import_path import add_project_to_sys_path
from mage_ai.shared.yaml import load_yaml

logger = logging.getLogger(__name__)

MAGE_PROJECT_TYPE_ENV_VAR = 'PROJECT_TYPE'
MAGE_CLUSTER_TYPE_ENV_VAR = 'CLUSTER_TYPE'

"""
Moved from repo_manager because repo_manager has too many dependencies
which can cause circular import errors.
"""

if is_test():
    DEFAULT_MAGE_DATA_DIR = '.'
else:
    DEFAULT_MAGE_DATA_DIR = os.path.join('~', '.mage_data')
MAGE_DATA_DIR_ENV_VAR = 'MAGE_DATA_DIR'


def base_repo_path_directory_name() -> str:
    return os.path.dirname(base_repo_path())


def get_repo_path(
    context_data: Dict = None,
    file_path: str = None,
    root_project: bool = False,
    absolute_path: bool = True,
    user=None,
) -> str:
    """
    Retrieve the repository path based on the given parameters.

    Args:
        file_path (str, optional): The path of a file within the repository.
        root_project (bool, optional): If True, returns the root project's repository path.
        absolute_path (bool, optional): If True, returns the absolute repository path;
            if False, returns the path relative to the base repository directory.
        user (str, optional): The user to use to get the active project. This only applies
            if multi project is enabled and root_project = False.

    Returns:
        str: The repository path as per the specified parameters.

    Note:
        This function provides flexibility in obtaining the repository path based on different
        scenarios. If a specific file path is provided, it attempts to determine the repository
        path for that file. If `root_project` is True, it returns the root project's repository
        path. The `absolute_path` parameter controls whether the returned path is absolute or
        relative to the base repository directory.

        If the active project is detected and not in root mode, the active project's repository
        path is used; otherwise, the base repository path is returned.

        If an absolute path is requested, the full repository path is returned. If a relative
        path is requested, an attempt is made to compute the path relative to the base repository
        directory.

    Examples:
        >>> get_repo_path('/path/to/file.txt')
        '/path/to/repo'

        >>> get_repo_path(root_project=True)
        '/path/to/root/project/repo'

        >>> get_repo_path(absolute_path=False)
        'relative/path/to/repo'
    """
    repo_path = base_repo_path()
    repo_path_use = None

    if not root_project:
        if project_platform_activated():
            from mage_ai.settings.platform import (
                build_active_project_repo_path,
                get_repo_paths_for_file_path,
            )

            if file_path:
                settings = get_repo_paths_for_file_path(file_path, repo_path)
                if settings and settings.get('full_path'):
                    repo_path_use = settings.get('full_path')

            if not repo_path_use:
                repo_path_use = build_active_project_repo_path(
                    context_data=context_data,
                    repo_path=repo_path,
                    user=user,
                )

    if repo_path_use:
        repo_path = repo_path_use

    if absolute_path:
        return repo_path

    try:
        return str(Path(repo_path).relative_to(base_repo_path_directory_name()))
    except ValueError:
        return None


def set_repo_path(repo_path: str) -> None:
    # One project, one path: opened through a symbolic link, the project kept its runs under
    # the link's name, apart from the runs of its real folder (L-048).
    given = os.path.abspath(repo_path)
    repo_path = os.path.realpath(repo_path)
    if given != repo_path:
        adopt_linked_data_folder(given, repo_path)
    os.environ[REPO_PATH_ENV_VAR] = repo_path
    add_project_to_sys_path(repo_path)
    use_project_tracking_uri(repo_path)
    set_project_platform_activated_flag()


def get_repo_name(repo_path: str = None, root_project: bool = False) -> str:
    # If root_project is False:
    # get_repo_path() == /home/src/test/nested_repo_project
    # If root_project is True:
    # get_repo_path() == /home/src/test
    repo_path = repo_path or get_repo_path(root_project=root_project)

    if project_platform_activated():
        # If root_project is False:
        # get_repo_path() == /home/src/test/nested_repo_project
        # If root_project is True:
        # get_repo_path() == /home/src/test

        # base_repo_dirname() == /home/src

        # If root_project is False:
        # /home/src/test/nested_repo_project relative_to /home/src == test/nested_repo_project
        # The case above will make the variables directory turn out to be:
        # /home/src/test/test/nested_repo_project (it adds the root_project twice).

        # If root_project is True:
        # /home/src/test relative_to /home/src == test

        return Path(repo_path).relative_to(
            base_repo_dirname() if root_project else base_repo_path(),
        )

    return os.path.basename(repo_path)


def get_data_dir() -> str:
    return os.getenv(MAGE_DATA_DIR_ENV_VAR) or DEFAULT_MAGE_DATA_DIR


def get_metadata_path(
    repo_path: str = None,
    root_project: bool = False
):
    if repo_path is None:
        repo_path = get_repo_path(root_project=root_project)
    return os.path.join(repo_path, PROJECT_METADATA_FILENAME)


@contextmanager
def in_project_folder(project: Optional[str] = None):
    """
    Runs its body, or the function it decorates, in the project's folder, where the relative
    paths of a block start (docs/design/blocks/data-loader.mdx). A job starts where the server
    did: with `mage start demo`, and in the Docker image, that is the folder above the project.
    """
    project = project or get_repo_path()
    try:
        started_in = os.getcwd()
    except FileNotFoundError:
        started_in = None
    if project and os.path.isdir(project):
        os.chdir(project)
    try:
        yield
    finally:
        if started_in and os.path.isdir(started_in):
            os.chdir(started_in)


def get_variables_dir(
    repo_path: Optional[str] = None,
    repo_config: Optional[Dict] = None,
    root_project: bool = False,
) -> str:
    """
    Fetches the variables directory for the project.

    Priority:
        0. MAGE_PROJECT_DATA_DIR, the exact folder, for the project that is open
        1. os.getenv(MAGE_DATA_DIR_ENV_VAR)
        2. 'variables_dir' from repo_config argument
        3. 'variables_dir' from project's metadata.yaml file
            This method will either read from the metadata.yaml file or the repo_config argument.
            It will not read from both.
        4. DEFAULT_MAGE_DATA_DIR

    Args:
        repo_path (str): Path to the project's root directory
        repo_config (Dict): Dictionary containing the project's metadata.yaml file

    Returns:
        str: Path to the variables directory
    """
    if repo_path is None:
        repo_path = get_repo_path(root_project=root_project)
    exact = os.getenv(PROJECT_DATA_DIR)
    if exact and os.path.realpath(repo_path) == os.path.realpath(base_repo_path()):
        # Relative to the project, as variables_dir: blocks run there.
        exact = os.path.join(repo_path, exact)
        os.makedirs(exact, exist_ok=True)
        return exact
    repo_name = get_repo_name(repo_path=repo_path, root_project=root_project)
    variables_dir = configured_variables_dir(repo_path, repo_config, root_project)

    if not variables_dir.startswith('s3') and not variables_dir.startswith('gs'):
        if os.path.isabs(variables_dir) and variables_dir != repo_path:
            # If the variables_dir is an absolute path and not same as repo_path
            try:
                return own_data_folder(variables_dir, repo_name, repo_path)
            except OSError:
                variables_dir = os.path.join(variables_dir, repo_name)
        else:
            variables_dir = os.path.abspath(
                os.path.join(repo_path, variables_dir),
            )
        try:
            os.makedirs(variables_dir, exist_ok=True)
        except Exception:
            pass

    return variables_dir


def configured_variables_dir(
    repo_path: str,
    repo_config: Optional[Dict] = None,
    root_project: bool = False,
) -> str:
    """
    The folder MAGE_DATA_DIR or the project's variables_dir names, before the project's own
    folder in it (get_variables_dir).
    """
    variables_dir = None
    if os.getenv(MAGE_DATA_DIR_ENV_VAR):
        variables_dir = os.getenv(MAGE_DATA_DIR_ENV_VAR)
    else:
        if repo_config is not None:
            variables_dir = repo_config.get('variables_dir')
        else:
            from mage_ai.data_preparation.shared.utils import get_template_vars_no_db

            metadata_path = get_metadata_path(
                repo_path=repo_path,
                root_project=root_project,
            )
            if os.path.exists(metadata_path):
                with open(metadata_path, 'r', encoding='utf-8') as f:
                    config_file_raw = f.read()
                    repo_config = load_yaml(config_file_raw) or {}
                    if repo_config.get('variables_dir'):
                        variables_dir = repo_config.get('variables_dir')
                        variables_dir = Template(variables_dir).render(**get_template_vars_no_db())
        if variables_dir is None:
            variables_dir = DEFAULT_MAGE_DATA_DIR
        variables_dir = os.path.expanduser(variables_dir)
    return variables_dir


def adopt_linked_data_folder(given: str, real: str) -> None:
    """
    The data folder a project opened through a link had under the link's name (its
    database, its runs), moved to the real folder's name, with a link left in its place so
    that an older MageML opened through the link finds it there. Two folders with data are
    two histories that cannot be merged: both stay, and a warning names them.
    """
    if os.path.basename(given) == os.path.basename(real):
        return
    try:
        root = configured_variables_dir(real)
    except Exception:
        return
    if root.startswith('s3') or root.startswith('gs') or not os.path.isabs(root) \
            or root == real:
        # In the project folder, or in a bucket: the same through the link.
        return
    linked = os.path.join(root, os.path.basename(given))
    resolved = os.path.join(root, os.path.basename(real))
    if os.path.islink(linked) or not os.path.isdir(linked) or \
            owner_of(linked) not in (None, given, real):
        return
    try:
        if os.path.isdir(resolved):
            if set(os.listdir(resolved)) - {OWNER}:
                logger.warning(
                    'Project %s is opened through the link %s. Its data is in %s; the data '
                    'kept through the link is in %s and is not shown. Move what you need '
                    'from it, then remove it.', real, given, resolved, linked,
                )
                return
            shutil.rmtree(resolved)
        os.rename(linked, resolved)
        os.symlink(resolved, linked)
        logger.info('Project %s: its data folder %s is now %s.', real, linked, resolved)
    except OSError as error:
        logger.warning('Project %s: could not move its data folder %s to %s: %s',
                       real, linked, resolved, error)

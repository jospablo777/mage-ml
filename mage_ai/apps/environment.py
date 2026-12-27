"""
The environment of the processes MageML starts for reports and apps: the project
(MAGE_REPO_PATH, on PYTHONPATH), this server's database and its variables folder, so
mage_ai.apps.dataset() in them reads what this server's pipelines wrote.
"""
import os
from typing import Dict, Optional

CHILD_PROCESS_ENV_VAR = 'MAGE_APP_PROCESS'


def database_url() -> str:
    """The server's own database, with a relative SQLite path made absolute: the render
    process runs in another folder, where a relative path names another file."""
    from mage_ai.orchestration.db import engine

    url = engine.url
    if url.drivername.startswith('sqlite') and url.database and url.database != ':memory:' \
            and not os.path.isabs(url.database):
        url = url.set(database=os.path.abspath(url.database))
    return url.render_as_string(hide_password=False)


def child_environment(repo_path: str) -> Dict[str, str]:
    from mage_ai.orchestration.constants import DATABASE_CONNECTION_URL_ENV_VAR
    from mage_ai.settings.data_folder import PROJECT_DATA_DIR
    from mage_ai.settings.repo import get_variables_dir

    repo = os.path.abspath(repo_path)
    env = dict(os.environ, MAGE_REPO_PATH=repo, PYTHONPATH=os.pathsep.join(
        p for p in (repo, os.environ.get('PYTHONPATH')) if p))
    env[DATABASE_CONNECTION_URL_ENV_VAR] = database_url()
    # dataset() in a report or an app gives its database session back after each read.
    env[CHILD_PROCESS_ENV_VAR] = '1'
    folder = data_dir(repo)
    if folder:
        env['MAGE_DATA_DIR'] = folder
    variables = get_variables_dir(repo_path=repo)
    if not variables.startswith(('s3', 'gs')):
        env[PROJECT_DATA_DIR] = os.path.abspath(variables)
    # ENV=test_mage points a process at ./test.db whatever the URL says; the child reads
    # the database of the process that started it.
    if env.get('ENV') == 'test_mage':
        env.pop('ENV')
    return env


def data_dir(repo: str) -> Optional[str]:
    """MAGE_DATA_DIR that gives the child this process's variables folder (settings/repo.py
    adds the project's name to an absolute MAGE_DATA_DIR other than the project), so block
    outputs are read where they were written, whatever decided the folder here."""
    from mage_ai.settings.repo import get_repo_name, get_variables_dir

    variables = get_variables_dir(repo_path=repo)
    if variables.startswith(('s3', 'gs')):
        return None
    variables = os.path.abspath(variables)
    if variables == repo:
        return repo
    name = get_repo_name(repo_path=repo)
    if os.path.basename(variables) == name:
        return os.path.dirname(variables)
    return None

"""
Where a project's MLflow is (`mlflow: tracking_uri:` in metadata.yaml). MLflow read only
MLFLOW_TRACKING_URI, so a project whose blocks set the address in code had its experiments in
one place, while the terminal and the server looked for its models in another (F-39).

The setting becomes MLFLOW_TRACKING_URI of this process when the project opens: blocks,
workers and runs inherit it. A value from the user's environment wins.
"""
import os
import re
from typing import Dict, Optional

from jinja2 import Template

from mage_ai.settings.constants import PROJECT_METADATA_FILENAME
from mage_ai.shared.yaml import load_yaml

TRACKING_URI = 'MLFLOW_TRACKING_URI'
# The value that came from a project, for the processes this one starts too.
FROM_PROJECT = 'MAGE_PROJECT_MLFLOW_TRACKING_URI'


def user_tracking_uri() -> Optional[str]:
    """MLFLOW_TRACKING_URI when the user set it, not the project's metadata.yaml."""
    value = os.environ.get(TRACKING_URI)
    return value if value and value != os.environ.get(FROM_PROJECT) else None


def project_tracking_uri(repo_path: str) -> Optional[str]:
    """The project's address; a file in it is relative to the project's folder."""
    path = os.path.join(repo_path, PROJECT_METADATA_FILENAME)
    if not os.path.isfile(path):
        return None
    with open(path, encoding='utf-8') as file:
        config = load_yaml(file.read())
    settings = config.get('mlflow') if isinstance(config, dict) else None
    uri = settings.get('tracking_uri') if isinstance(settings, dict) else None
    if not uri:
        return None
    from mage_ai.data_preparation.shared.utils import get_template_vars_no_db

    uri = Template(str(uri)).render(**get_template_vars_no_db()).strip()
    if uri in ('', 'None'):  # env_var() of a variable that is not set
        return None
    # sqlite:///relative.db (three slashes) and sqlite:////absolute.db (four).
    database = re.match(r'^(sqlite:///)([^/:].*)$', uri)
    if database:
        return database[1] + _in_project(repo_path, database[2])
    if '://' not in uri and not uri.startswith(('file:', 'databricks', 'uc:')):
        return _in_project(repo_path, uri)
    return uri


def _in_project(repo_path: str, path: str) -> str:
    return os.path.normpath(os.path.join(os.path.abspath(repo_path), os.path.expanduser(path)))


def use_project_tracking_uri(repo_path: str) -> None:
    if user_tracking_uri():
        return
    try:
        uri = project_tracking_uri(repo_path)
    except Exception as error:
        import logging

        logging.getLogger(__name__).warning(
            'mlflow.tracking_uri in %s is not used: %s: %s',
            os.path.join(repo_path, PROJECT_METADATA_FILENAME), type(error).__name__, error)
        uri = None
    values: Dict[str, Optional[str]] = {TRACKING_URI: uri, FROM_PROJECT: uri}
    for name, value in values.items():
        if value:
            os.environ[name] = value
        elif os.environ.get(FROM_PROJECT) or name == FROM_PROJECT:
            os.environ.pop(name, None)

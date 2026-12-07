# ruff: noqa
import os

SERVER_HOST = os.getenv('HOST', 'localhost')
SERVER_PORT = os.getenv('PORT', 5789)

DATA_PREP_SERVER_PORT = os.getenv('DATA_PREP_SERVER_PORT', 6789)

DATAFRAME_OUTPUT_SAMPLE_COUNT = 10

# The Mage release MageML is based on.
UPSTREAM_MAGE_VERSION = '0.9.79'



def _version() -> str:
    """
    MageML's version: from the repository's pyproject.toml in a source checkout (right
    even before `uv sync` refreshes an editable install's metadata), else from the installed
    package. A constant here was left at 0.6.0 when 0.7.0 shipped: the header showed 0.6.0
    and the update check offered 0.7.0 to people on it.
    """
    from pathlib import Path

    pyproject = Path(__file__).resolve().parents[2] / 'pyproject.toml'
    try:
        import tomllib

        project = tomllib.loads(pyproject.read_text(encoding='utf-8')).get('project') or {}
        if project.get('name') == 'mage-ml' and project.get('version'):
            return str(project['version'])
    except (OSError, ValueError):
        pass
    try:
        from importlib.metadata import PackageNotFoundError, version

        return version('mage-ml')
    except PackageNotFoundError:
        return '0.0.0'


VERSION = _version()

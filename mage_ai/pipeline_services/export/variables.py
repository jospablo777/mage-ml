"""
The `env` maps of the project and its pipelines (environment_variables.py) in a service: the
image sets them, and a value given when the container starts replaces them, as the process's
own do in MageML.
"""
from typing import Dict, List

import yaml

from mage_ai.data_preparation import environment_variables
from mage_ai.data_preparation.shared.utils import get_template_vars
from mage_ai.shared.jinja import compiled

from .base import Capture
from .connectors import SECRET_SETTING

# Stands for what a template of the project's metadata.yaml would fill in.
FILLED = 'mage-filled-when-it-runs'


def capture_variables(pipeline, capture_: Capture, problems: List[str]) -> None:
    try:
        if capture_.local:
            # A run on this machine: with its secrets, which stay out of the manifest.
            capture_.local_env.update(environment_variables.variables(pipeline))
            return
        found = {**_project(capture_), **environment_variables.parse(
            pipeline.env, f'pipeline {pipeline.uuid}')}
    except environment_variables.EnvironmentVariablesError as error:
        problems.append(str(error))
        return
    for name, value in found.items():
        if '{{' in value or FILLED in value:
            note = (f'env: {name} is read from a secret or a variable, which the image does not '
                    'hold: set it when the service starts.')
            if note not in capture_.notes:
                capture_.notes.append(note)
        elif SECRET_SETTING.search(name):
            problems.append(
                f'env: {name} looks like a secret, and an image shows its variables to whoever '
                "has it. Write it as \"{{ mage_secret_var('...') }}\" or \"{{ env_var('...') }}\", "
                'and set it when the service starts.')
        elif '\n' in value:
            problems.append(f'env: {name} has more than one line, which a Dockerfile can not '
                            'set. Set it when the service starts instead.')
        elif capture_.variables.setdefault(name, value) != value:
            problems.append(
                f'env: pipeline {pipeline.uuid} sets {name} to {value!r} and another pipeline of '
                f'the service to {capture_.variables[name]!r}; a service has one value. Export '
                'them as two services, or use the same value.')


def _project(capture_: Capture) -> Dict[str, str]:
    # Without the secrets its templates would fill in.
    path = capture_.project / 'metadata.yaml'
    if not path.is_file():
        return {}
    text = compiled(path.read_text(encoding='utf-8')).render(
        **{name: lambda *args, **kwargs: FILLED for name in get_template_vars()})
    config = yaml.safe_load(text) or {}
    return environment_variables.parse(config.get('env'), 'the project')


def dockerfile_variables(capture_: Capture) -> str:
    lines = []
    for name, value in sorted(capture_.variables.items()):
        escaped = value.replace('\\', '\\\\').replace('"', '\\"').replace('$', '\\$')
        lines.append(f'{name}="{escaped}"')
    if not lines:
        return ''
    return ("# The env map of the project's metadata.yaml files.\nENV "
            + ' \\\n    '.join(lines) + '\n')

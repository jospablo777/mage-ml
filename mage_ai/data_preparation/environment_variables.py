"""
The environment variables of a project or a pipeline: the `env` map of its metadata.yaml, for
its Python, R and Rust blocks and the programs they start (F-20). A pipeline with only Rust
blocks runs no Python code of the project that could set one.

    env:
      POLARS_ROW_GROUP_PREFETCH_SIZE: 8
      API_TOKEN: "{{ mage_secret_var('api_token') }}"

A pipeline's value replaces its project's, and a variable the MageML process already has
replaces both, so a deployment changes it without editing the file.
"""
import os
import re
import threading
from contextlib import contextmanager
from functools import wraps
from typing import Any, Dict, Iterator, List, Tuple

NAME = re.compile(r'[A-Za-z_][A-Za-z0-9_]*')


class EnvironmentVariablesError(ValueError):
    """The `env` map can't be read as variables; another attempt would end the same."""

    retryable = False


def parse(config: Any, where: str) -> Dict[str, str]:
    """The variables as text. A null value leaves its variable out."""
    if not config:
        return {}
    if not isinstance(config, dict):
        raise EnvironmentVariablesError(
            f'env of {where} must be a map of names and values, such as `LOG_LEVEL: debug`.')
    found = {}
    for name, value in config.items():
        if not NAME.fullmatch(str(name)):
            raise EnvironmentVariablesError(
                f'env of {where}: {name!r} is not a name for an environment variable (letters, '
                'digits and _, without a digit first).')
        if isinstance(value, (dict, list)):
            raise EnvironmentVariablesError(
                f'env of {where}: {name} must be a text, a number or true/false; for a list or '
                'a map, write its JSON between quotes.')
        if value is None:
            continue
        found[str(name)] = str(value).lower() if isinstance(value, bool) else str(value)
    return found


def variables(pipeline) -> Dict[str, str]:
    """The project's variables and the pipeline's, which win, with their templates filled."""
    from mage_ai.data_preparation.repo_manager import get_repo_config
    from mage_ai.data_preparation.shared.utils import get_template_vars
    from mage_ai.shared.jinja import compiled

    own = parse(getattr(pipeline, 'env', None), f'pipeline {getattr(pipeline, "uuid", "")}')
    # The project's metadata.yaml is rendered when it is read; the pipeline's is not, so that
    # saving the pipeline never writes a secret into it.
    own = {name: compiled(value).render(**get_template_vars()) if '{{' in value else value
           for name, value in own.items()}
    repo_path = getattr(pipeline, 'repo_path', None)
    project = getattr(get_repo_config(repo_path=repo_path), 'env', None) if repo_path else None
    return {**parse(project, 'the project'), **own}


_lock = threading.Lock()
# The values set here, by variable, a value for each block that runs with it: the blocks of a
# pipeline run at once in threads and share os.environ.
_open: Dict[str, List[str]] = {}


def active() -> Tuple[Tuple[str, str], ...]:
    """The variables set here now. A process kept for later blocks is only for blocks with
    the same ones (warm_workers.py)."""
    with _lock:
        return tuple(sorted((name, values[-1]) for name, values in _open.items()))


@contextmanager
def applied(pipeline) -> Iterator[None]:
    """os.environ, which child programs inherit, with the variables of the pipeline."""
    found = variables(pipeline) if pipeline is not None else {}
    if not found:
        yield
        return
    with _lock:
        found = {name: value for name, value in found.items()
                 if name in _open or name not in os.environ}
        for name, value in found.items():
            _open.setdefault(name, []).append(value)
            os.environ[name] = value
    try:
        yield
    finally:
        with _lock:
            for name, value in found.items():
                values = _open[name]
                values.remove(value)
                if values:
                    os.environ[name] = values[-1]
                else:
                    del _open[name]
                    os.environ.pop(name, None)


def with_variables(method):
    """For the methods of a block that run its code."""

    @wraps(method)
    def run(self, *args, **kwargs):
        with applied(self.pipeline):
            return method(self, *args, **kwargs)

    return run

"""
`mage variables`: a pipeline's global variables, the values its blocks read as keyword
arguments and a trigger's variables override. They are kept with the pipeline's code
(metadata.yaml), so they are not for secrets: `mage secrets` keeps those.
"""
import json
from typing import Any, Dict, Optional

import typer

from mage_ai.cli.app import PROJECT_HELP, ProjectCommands, _e, app
from mage_ai.cli.messages import close_names, error

variables_app = typer.Typer(
    cls=ProjectCommands, help="List, set and unset a pipeline's global variables.")
app.add_typer(variables_app, name='variables')

PROJECT = typer.Argument(..., help=PROJECT_HELP)
PIPELINE = typer.Argument(..., help="the pipeline's UUID.")
NAME = typer.Argument(..., help="the variable's name, as blocks read it from kwargs.")
VALUE = typer.Argument(..., help='the value: JSON when it reads as JSON (42, true, null, '
                       '[1, 2], {"a": 1}), text otherwise; quote it ("\\"042\\"") to keep a '
                       'number as text.')
JSON_OUTPUT = typer.Option(False, '--json', help='print the variables as JSON.')


def _setup(project_path: str, command: str) -> str:
    from mage_ai.cli.triggers import _setup as setup

    return setup(project_path, command)


def _pipeline(project_path: str, pipeline_uuid: str, command: str):
    from mage_ai.data_preparation.models.pipeline import Pipeline

    names = Pipeline.get_all_pipelines(project_path)
    if pipeline_uuid not in names:
        close = close_names(pipeline_uuid, names)
        suggestion = f' Did you mean: {", ".join(close)}?' if close else ''
        error(f'No pipeline {pipeline_uuid}.{suggestion} mage pipelines list shows them.',
              command)
        raise typer.Exit(code=4)
    return Pipeline.get(pipeline_uuid, repo_path=project_path)


def _variables(pipeline, project_path: str) -> Dict[str, Any]:
    from mage_ai.data_preparation.variable_manager import get_global_variables

    return get_global_variables(pipeline.uuid, pipeline=pipeline, repo_path=project_path) or {}


def parse_value(text: str) -> Any:
    """A value as the command line gives it: JSON when it reads as JSON, else the text."""
    try:
        return json.loads(text)
    except ValueError:
        return text


def _shown(value: Any) -> str:
    return value if isinstance(value, str) else json.dumps(value, ensure_ascii=False)


@variables_app.command('list')
def list_variables(
    project_path: str = PROJECT,
    pipeline_uuid: str = PIPELINE,
    as_json: bool = JSON_OUTPUT,
):
    """List a pipeline's global variables with their values and types."""
    command = 'variables list'
    project_path = _setup(project_path, command)
    pipeline = _pipeline(project_path, pipeline_uuid, command)
    variables = _variables(pipeline, project_path)
    if as_json:
        typer.echo(json.dumps(variables, indent=2, default=str, ensure_ascii=False))
        return
    if not variables:
        typer.echo(f'{pipeline_uuid} has no global variables: mage variables set '
                   f'<project> {pipeline_uuid} <name> <value> adds one.')
        return
    width = max(len('NAME'), *(len(name) for name in variables))
    kinds = {name: type(value).__name__ for name, value in variables.items()}
    kind_width = max(len('TYPE'), *(len(kind) for kind in kinds.values()))
    typer.echo(f'{"NAME":<{width}}  {"TYPE":<{kind_width}}  VALUE')
    for name in sorted(variables):
        typer.echo(f'{name:<{width}}  {kinds[name]:<{kind_width}}  {_shown(variables[name])}')


@variables_app.command('set')
def set_variable(
    project_path: str = PROJECT,
    pipeline_uuid: str = PIPELINE,
    name: str = NAME,
    value: str = VALUE,
):
    """
    Set a global variable of a pipeline: a new one, or a new value. A variable with a
    declared type (variable_types) is checked against it.
    """
    from mage_ai.data_preparation.variable_manager import set_global_variable

    command = 'variables set'
    project_path = _setup(project_path, command)
    if not name.isidentifier():
        error(f'{name!r} is not a name blocks can read as a keyword argument: letters, digits '
              'and _, not starting with a digit.', command)
        raise typer.Exit(code=2)
    pipeline = _pipeline(project_path, pipeline_uuid, command)
    before: Optional[Dict[str, Any]] = _variables(pipeline, project_path)
    parsed = parse_value(value)
    try:
        set_global_variable(pipeline_uuid, name, parsed, repo_path=project_path)
    except Exception as problem:
        error(f'{name} was not set: {_e(str(problem))}', command)
        raise typer.Exit(code=1)
    stored = _variables(_pipeline(project_path, pipeline_uuid, command), project_path)
    verb = 'Changed' if name in before else 'Set'
    typer.echo(f'{verb} {pipeline_uuid}.{name} = {_shown(stored.get(name, parsed))} '
               f'({type(stored.get(name, parsed)).__name__}).')


@variables_app.command('unset')
def unset_variable(
    project_path: str = PROJECT,
    pipeline_uuid: str = PIPELINE,
    name: str = NAME,
):
    """Remove a global variable of a pipeline. Blocks that read it get None."""
    from mage_ai.data_preparation.variable_manager import delete_global_variable

    command = 'variables unset'
    project_path = _setup(project_path, command)
    pipeline = _pipeline(project_path, pipeline_uuid, command)
    names = list(_variables(pipeline, project_path))
    if name not in names:
        close = close_names(name, names)
        suggestion = f' Did you mean: {", ".join(close)}?' if close else ''
        error(f'{pipeline_uuid} has no global variable {name}.{suggestion} '
              f'mage variables list <project> {pipeline_uuid} shows them.', command)
        raise typer.Exit(code=4)
    delete_global_variable(pipeline_uuid, name, repo_path=project_path)
    typer.echo(f'Unset {pipeline_uuid}.{name}.')

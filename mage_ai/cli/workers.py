"""Python workers: listing, preparing, creating and assigning them."""
import os
from typing import List, Optional

import typer

from mage_ai.cli.app import OrderCommands, app, require_project
from mage_ai.cli.services import SERVICE_PROJECT, _service_error

workers_app = typer.Typer(
    cls=OrderCommands,
    help='Python workers: named environments in python_workers/<name>/ that blocks select.',
    pretty_exceptions_show_locals=False,
)


app.add_typer(workers_app, name='workers')


@workers_app.command('list')
def workers_list(project: str = SERVICE_PROJECT):
    """The project's Python workers and whether each is prepared for its lock."""
    from mage_ai.data_preparation import environments

    try:
        workers = environments.named_workers(os.path.realpath(project))
    except environments.PipelineEnvironmentError as error:
        _service_error(error)
    if not workers:
        typer.echo('No Python workers: add one with mage workers new <name> --template feast, '
                   f'or a uv project in {environments.WORKERS_DIR}/<name>/.')
        return
    for alias, worker in workers.items():
        state = 'prepared' if worker.prepared else 'not prepared'
        name = f'{alias} ({worker.label})' if worker.label else alias
        typer.echo(f'{name}  Python {worker.python}  {state}  ({worker.relative_definition()})')


WORKER_NAMES = typer.Argument(None, help='the workers; all of them by default.')


@workers_app.command('prepare')
def workers_prepare(
    names: List[str] = WORKER_NAMES,
    project: str = SERVICE_PROJECT,
):
    """Builds each worker's environment from its uv.lock (uv sync --locked)."""
    from mage_ai.data_preparation import environments

    try:
        workers = environments.named_workers(os.path.realpath(project))
        chosen = names or list(workers)
        for name in chosen:
            worker = workers.get(environments.normalized_alias(name))
            if worker is None:
                raise environments.PipelineEnvironmentError(
                    f'There is no Python worker {name}; workers: '
                    f'{", ".join(workers) or "none"}.'
                )
            if worker.prepared:
                typer.echo(f'{worker.alias}: prepared already.')
                continue
            environments.prepare(worker, log=typer.echo)
            typer.echo(f'{worker.alias}: prepared.')
    except environments.PipelineEnvironmentError as error:
        _service_error(error)


WORKER_TEMPLATE = typer.Option('empty', '--template', help='what it starts with: empty, feast, '
                               'mlflow, ml-inference or polars.')


WORKER_LABEL = typer.Option(None, '--label', help='the name the editor shows, such as '
                            '"Feast worker"; the template\'s by default.')


WORKER_PREPARE = typer.Option(True, '--prepare/--no-prepare', help='lock and prepare it now.')


@workers_app.command('new')
def workers_new(
    name: str = typer.Argument(..., help='its name in YAML, such as feast.'),
    template: str = WORKER_TEMPLATE,
    label: Optional[str] = WORKER_LABEL,
    prepare: bool = WORKER_PREPARE,
    project: str = SERVICE_PROJECT,
):
    """Adds a Python worker in python_workers/<name>/ from a template, locked and prepared."""
    from mage_ai.data_preparation import environments

    repo = os.path.realpath(project)
    try:
        folder = environments.new_worker(repo, name, template, label=label)
        typer.echo(f'Wrote {os.path.relpath(folder / "pyproject.toml", repo)}.')
        if not prepare:
            typer.echo(f'Lock it with: uv lock --project {os.path.relpath(folder, repo)}')
            return
        environments._run([environments._uv(), 'lock', '--project', str(folder)], typer.echo)
        worker = environments.named_workers(repo)[environments.normalized_alias(name)]
        environments.prepare(worker, log=typer.echo)
        typer.echo(f'{worker.display_name} ({worker.alias}): prepared. Commit '
                   f'{os.path.relpath(folder, repo)}/pyproject.toml and uv.lock.')
    except environments.PipelineEnvironmentError as error:
        _service_error(error)


WORKER_BLOCKS = typer.Option(None, '--blocks', help='the blocks, comma separated.')


WORKER_CHAIN = typer.Option(None, '--chain', help='a block: every block of its chain, as '
                            'compiling plans it.')


@workers_app.command('assign')
def workers_assign(
    worker: str = typer.Argument(..., help="a worker, mage for MageML's Python, or pipeline "
                                 "for the pipeline's."),
    pipeline_uuid: str = typer.Argument(..., help='the pipeline.'),
    blocks: Optional[str] = WORKER_BLOCKS,
    chain: Optional[str] = WORKER_CHAIN,
    project: str = SERVICE_PROJECT,
):
    """Sets the Python worker of several blocks, or of a whole chain, at once."""
    from mage_ai.data_preparation import environments
    from mage_ai.data_preparation.models.pipeline import Pipeline
    from mage_ai.orchestration import planning

    repo = require_project(project)
    pipeline = Pipeline.get(pipeline_uuid, repo_path=repo, check_if_exists=True)
    if pipeline is None:
        _service_error(f'There is no pipeline {pipeline_uuid} in {repo}.')
    chosen = [b.strip() for b in (blocks or '').split(',') if b.strip()]
    if chain:
        group = planning.plan_pipeline(pipeline, groups=True, segments=False).group_of(chain)
        if group is None:
            _service_error(f'Pipeline {pipeline_uuid} has no block {chain}.')
        chosen += [uuid for uuid in group if uuid not in chosen]
    if not chosen:
        _service_error('Name the blocks with --blocks a,b or a chain with --chain <block>.')
    try:
        changed = environments.assign_worker(
            pipeline, chosen, None if worker == 'pipeline' else worker,
        )
    except environments.PipelineEnvironmentError as error:
        _service_error(error)
    typer.echo(f'{len(changed)} of {len(chosen)} blocks changed'
               + (f': {", ".join(changed)}.' if changed else '.'))

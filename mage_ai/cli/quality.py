"""
Commands that check and explain runs: data contracts, run records and reproducing a run,
model releases, monitors, partitions, change previews and approval steps.
"""
import json
import logging
import os
import sys
from typing import List, Union

import typer
from rich import print

from mage_ai.cli.app import _e, app
from mage_ai.settings.repo import add_project_to_sys_path


def _contract_block(project_path: str, pipeline_uuid: str, block_uuid: str):
    from mage_ai.settings.repo import set_repo_path

    set_repo_path(project_path)
    add_project_to_sys_path(project_path)

    from mage_ai.data_preparation.models.pipeline import Pipeline

    pipeline = Pipeline.get(pipeline_uuid, repo_path=project_path, check_if_exists=True)
    block = pipeline.get_block(block_uuid) if pipeline else None
    if block is None:
        print(f'[red]Block {_e(block_uuid)} does not exist in pipeline {_e(pipeline_uuid)}.[/red]')
        raise typer.Exit(code=2)
    return block


@app.command('contract-draft')
def contract_draft(
    project_path: str = typer.Argument(..., help='path of the MageML project.'),
    pipeline_uuid: str = typer.Argument(..., help='uuid of the pipeline.'),
    block_uuid: str = typer.Argument(..., help='uuid of the block whose output to describe.'),
    name: Union[str, None] = typer.Option(None, help='contract name; the block uuid by default.'),
    write: bool = typer.Option(False, help='save it as contracts/<name>.yaml.'),
    force: bool = typer.Option(False, help='replace an existing contract file.'),
):
    """
    Draft a data contract from a block's stored output (run the block first): its
    columns, types and which columns have no missing values. Add ranges, allowed values
    and unique keys, then set the contract in the block's settings.
    """
    from mage_ai.data_preparation import contracts

    project_path = os.path.realpath(project_path)
    block = _contract_block(project_path, pipeline_uuid, block_uuid)
    name = name or block.uuid.replace('/', '_')
    try:
        document = contracts.draft(block, name)
    except contracts.ContractError as error:
        print(f'[red]{_e(error)}[/red]')
        raise typer.Exit(code=2)
    if write:
        path = contracts.contracts_dir(project_path) / f'{name}.yaml'
        if path.exists() and not force:
            print(f'[red]{_e(path)} exists; pass --force to replace it.[/red]')
            raise typer.Exit(code=2)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(document, encoding='utf-8')
        typer.echo(f'Wrote {path}')
    else:
        typer.echo(document, nl=False)


@app.command('contract-check')
def contract_check(
    project_path: str = typer.Argument(..., help='path of the MageML project.'),
    pipeline_uuid: str = typer.Argument(..., help='uuid of the pipeline.'),
    block_uuid: str = typer.Argument(..., help='uuid of the block with a contract.'),
    partition: Union[str, None] = typer.Option(
        None, help="a pipeline run's execution partition; the notebook output by default.",
    ),
):
    """
    Check a block's stored output against its data contract. Exits with 1 when the
    output breaks it, 2 when the check cannot run.
    """
    from mage_ai.data_preparation import contracts

    project_path = os.path.realpath(project_path)
    block = _contract_block(project_path, pipeline_uuid, block_uuid)
    try:
        checked = contracts.check_output(block, execution_partition=partition)
    except contracts.ContractError as error:
        print(f'[red]{_e(error)}[/red]')
        raise typer.Exit(code=2)
    if checked is None:
        typer.echo(f'Block {block_uuid} has no contract, or its enforcement is off.')
        return
    binding, report = checked
    typer.echo(contracts.summary(binding, report))
    if not report['passed']:
        raise typer.Exit(code=1)


@app.command('contract-compat')
def contract_compat(
    project_path: str = typer.Argument(..., help='path of the MageML project.'),
    name: str = typer.Argument(..., help='name of the contract (contracts/<name>.yaml).'),
    base: str = typer.Option(
        'HEAD', help='the git revision to compare with, such as origin/main in CI.',
    ),
):
    """
    Compare a contract with its version at a git revision: the changes, which ones break
    what readers rely on, and whether the version number fits. Exits with 1 when a
    breaking change keeps the major version or a change keeps the version, 2 when the
    comparison cannot run.
    """
    from mage_ai.data_preparation import contracts

    try:
        result = contracts.compatibility(name, os.path.realpath(project_path), base=base)
    except contracts.ContractError as error:
        print(f'[red]{_e(error)}[/red]')
        raise typer.Exit(code=2)
    if result.get('new'):
        typer.echo(f'Contract {name} is new since {base}.')
        return
    if not result['changes']:
        typer.echo(f'Contract {name} has not changed since {base}.')
        return
    typer.echo(
        f"Contract {name}: {result['old_version'] or 'no version'} at {base}, "
        f"{result['new_version'] or 'no version'} now."
    )
    for change in result['changes']:
        typer.echo(f"- {'breaking' if change['breaking'] else 'compatible'}: {change['message']}")
    if result['problem']:
        print(f"[red]{_e(result['problem'].capitalize())}.[/red]")
        raise typer.Exit(code=1)


def _run_records_setup(project_path: str, pipeline_uuid: str):
    from mage_ai.settings.repo import set_repo_path

    set_repo_path(project_path)
    add_project_to_sys_path(project_path)

    from mage_ai.data_preparation.models.pipeline import Pipeline
    from mage_ai.orchestration.db import db_connection
    from mage_ai.orchestration.db.database_manager import database_manager

    # Its tables first: in a project whose server never started, golden, preview, run-diff
    # and reproduce failed with SQLAlchemy's "no such table: pipeline_run" (a no-op when
    # they are current).
    database_manager.run_migrations(log_level=logging.WARNING)
    db_connection.start_session()
    pipeline = Pipeline.get(pipeline_uuid, repo_path=project_path, check_if_exists=True)
    if pipeline is None:
        print(f'[red]Pipeline {_e(pipeline_uuid)} does not exist in {_e(project_path)}.[/red]')
        raise typer.Exit(code=2)
    return pipeline


def _pipeline_run(pipeline, run_id: int):
    from mage_ai.orchestration.db.models.schedules import PipelineRun

    run = PipelineRun.get(run_id)
    if run is None or run.pipeline_uuid != pipeline.uuid:
        print(f'[red]Pipeline run {_e(run_id)} of {_e(pipeline.uuid)} does not exist.[/red]')
        raise typer.Exit(code=2)
    return run


@app.command('run-diff')
def run_diff(
    project_path: str = typer.Argument(..., help='path of the MageML project.'),
    pipeline_uuid: str = typer.Argument(..., help='uuid of the pipeline.'),
    first_run_id: int = typer.Argument(..., help='id of the earlier pipeline run.'),
    second_run_id: int = typer.Argument(..., help='id of the later pipeline run.'),
    as_json: bool = typer.Option(False, '--json', help='print the comparison as JSON.'),
):
    """
    Compare what two runs of a pipeline ran with: code (with a diff of each changed file),
    Python, MageML and package versions, variables, and which blocks' outputs differ.
    """
    from mage_ai.orchestration import run_records

    project_path = os.path.realpath(project_path)
    pipeline = _run_records_setup(project_path, pipeline_uuid)
    runs = [_pipeline_run(pipeline, run_id) for run_id in (first_run_id, second_run_id)]
    try:
        comparison = run_records.compare(pipeline, *runs)
    except run_records.RunRecordError as error:
        print(f'[red]{_e(error)}[/red]')
        raise typer.Exit(code=2)
    if as_json:
        typer.echo(json.dumps(comparison, indent=2, default=str))
    else:
        typer.echo(run_records.format_comparison(comparison))


@app.command('reproduce')
def reproduce(
    project_path: str = typer.Argument(..., help='path of the MageML project.'),
    pipeline_uuid: str = typer.Argument(..., help='uuid of the pipeline.'),
    run_id: int = typer.Argument(..., help='id of the pipeline run to reproduce.'),
    yes: bool = typer.Option(False, '--yes', '-y', help='run without asking first.'),
    report: Union[str, None] = typer.Option(None, help='also write the result as JSON here.'),
    keep: bool = typer.Option(False, help='keep the restored copy of the project.'),
):
    """
    Run a pipeline run again with the code it ran with (restored from its run record),
    its variables and its execution date, then compare every block's outputs with the
    original run's. The pipeline runs in full, so exporters write again.
    """
    from mage_ai.orchestration import run_records

    project_path = os.path.realpath(project_path)
    pipeline = _run_records_setup(project_path, pipeline_uuid)
    original = _pipeline_run(pipeline, run_id)
    if not yes and not typer.confirm(
        f'This runs {pipeline_uuid} again, exporters included. Continue?',
    ):
        raise typer.Exit(code=1)
    try:
        result = run_records.reproduce(pipeline, original, log=typer.echo, keep=keep)
    except run_records.RunRecordError as error:
        print(f'[red]{_e(error)}[/red]')
        raise typer.Exit(code=2)
    if report:
        with open(report, 'w', encoding='utf-8') as file:
            json.dump(result, file, indent=2, default=str)
    typer.echo(run_records.format_reproduction(result))
    if not result['passed']:
        raise typer.Exit(code=1)


@app.command('reproduce-run', hidden=True)
def reproduce_run(
    project_path: str = typer.Argument(..., help='path of the restored project.'),
    pipeline_uuid: str = typer.Argument(..., help='uuid of the pipeline.'),
    run_id: int = typer.Argument(..., help='id of the original pipeline run.'),
    report: str = typer.Option(..., help='where to write the new run id.'),
):
    """The second half of `mage reproduce`, run in the restored copy of the project."""
    project_path = os.path.realpath(project_path)
    # The restored code, not a project of the same name in the working folder.
    sys.path.insert(0, os.path.dirname(project_path))
    add_project_to_sys_path(project_path)
    try:
        # The project first: importing the models binds the database of the project set then.
        pipeline = _run_records_setup(project_path, pipeline_uuid)
        from mage_ai.orchestration import run_records
        from mage_ai.orchestration.db.models.schedules import PipelineRun

        original = PipelineRun.get(run_id)
        run = run_records.run_reproduction(pipeline, original, log=typer.echo)
        result = dict(pipeline_run_id=run.id, status=str(run.status))
    except Exception as error:
        result = dict(error=f'{type(error).__name__}: {error}')
    with open(report, 'w', encoding='utf-8') as file:
        json.dump(result, file)


def _releases_setup(project_path: str):
    from mage_ai.settings.repo import set_repo_path

    project_path = os.path.realpath(project_path)
    set_repo_path(project_path)
    return project_path


@app.command('release-status')
def release_status(
    project_path: str = typer.Argument(..., help='path of the MageML project.'),
    model: str = typer.Argument(..., help='name of the registered model.'),
    version: Union[str, None] = typer.Option(None, help='evaluate this version now.'),
):
    """
    Show a model's release policy, the version holding its alias and its release log;
    with --version, evaluate that version against the policy and the current champion.
    """
    from mage_ai.orchestration import releases

    project_path = _releases_setup(project_path)
    try:
        policy = releases.load_policy(model, project_path)
        if policy is None:
            print(f'[red]{_e(model)} has no release policy in releases/.[/red]')
            raise typer.Exit(code=2)
        champion = releases.champion_of(releases._client(), policy)
        typer.echo(
            f'{model}: {policy.alias} is version {champion.version if champion else "none"}; '
            f'approval {policy.approval}.'
        )
        for entry in releases.release_log(project_path, model)[-10:]:
            typer.echo(
                f'- {entry["at"]} {entry["action"]} to version {entry["version"]} '
                f'(was {entry["previous"] or "none"}) by {entry["actor"]}'
            )
        if version:
            typer.echo(releases.summary(releases.evaluate_version(policy, version)))
    except releases.ReleaseError as error:
        print(f'[red]{_e(error)}[/red]')
        raise typer.Exit(code=2)


@app.command('release-promote')
def release_promote(
    project_path: str = typer.Argument(..., help='path of the MageML project.'),
    model: str = typer.Argument(..., help='name of the registered model.'),
    version: str = typer.Argument(..., help='the version to promote.'),
    force: bool = typer.Option(False, help='promote even if the release check does not pass.'),
):
    """
    Evaluate a version against the model's release policy and, if it passes, move the
    policy's alias to it.
    """
    import getpass

    from mage_ai.orchestration import releases

    project_path = _releases_setup(project_path)
    try:
        policy = releases.load_policy(model, project_path)
        if policy is None:
            print(f'[red]{_e(model)} has no release policy in releases/.[/red]')
            raise typer.Exit(code=2)
        evaluation = releases.evaluate_version(policy, version)
        typer.echo(releases.summary(evaluation))
        if evaluation['decision'] != 'pass' and not force:
            print('[red]Not promoted; pass --force to promote anyway.[/red]')
            raise typer.Exit(code=1)
        entry = releases.promote(
            project_path, model, version, evaluation['champion'], getpass.getuser(),
        )
    except releases.ReleaseError as error:
        print(f'[red]{_e(error)}[/red]')
        raise typer.Exit(code=2)
    typer.echo(f'{model} {entry["alias"]} is now version {entry["version"]}.')


@app.command('release-rollback')
def release_rollback(
    project_path: str = typer.Argument(..., help='path of the MageML project.'),
    model: str = typer.Argument(..., help='name of the registered model.'),
):
    """Give the model's alias back to the version that held it before the last promotion."""
    import getpass

    from mage_ai.orchestration import releases

    project_path = _releases_setup(project_path)
    try:
        entry = releases.rollback(project_path, model, getpass.getuser())
    except releases.ReleaseError as error:
        print(f'[red]{_e(error)}[/red]')
        raise typer.Exit(code=2)
    typer.echo(f'{model} {entry["alias"]} is back to version {entry["version"]}.')


@app.command('monitor-status')
def monitor_status(
    project_path: str = typer.Argument(..., help='path of the MageML project.'),
    monitor: str = typer.Argument(..., help='name of the monitor (monitors/<name>.yaml).'),
    runs: int = typer.Option(10, help='how many of the latest runs to show.'),
):
    """Show a monitor's checks for the latest pipeline runs it watched."""
    from mage_ai.orchestration import monitors

    project_path = os.path.realpath(project_path)
    try:
        definition = monitors.load_monitor(monitor, project_path)
        pipeline = _run_records_setup(project_path, definition.pipeline)
    except monitors.MonitorError as error:
        print(f'[red]{_e(error)}[/red]')
        raise typer.Exit(code=2)
    history = monitors.saved(pipeline, definition)[-runs:]
    if not history:
        typer.echo(f'Monitor {monitor} has not checked a run yet.')
        return
    for record in history:
        typer.echo(f'Pipeline run {record["pipeline_run_id"]}: ' + monitors.summary(record))


@app.command('monitor-silence')
def monitor_silence(
    project_path: str = typer.Argument(..., help='path of the MageML project.'),
    monitor: str = typer.Argument(..., help='name of the monitor (monitors/<name>.yaml).'),
    hours: Union[float, None] = typer.Option(
        None, help='how long its notifications stop, at most 720 hours.',
    ),
    reason: str = typer.Option('', help='why, shown with the silence.'),
    clear: bool = typer.Option(False, '--clear', help='end the silence now.'),
):
    """
    Silence a monitor's notifications for a while, a known failure being worked on. Its
    checks still run and fail_block still fails the block.
    """
    from mage_ai.orchestration import monitors

    project_path = os.path.realpath(project_path)
    if clear == (hours is not None):
        print('[red]Pass --hours or --clear.[/red]')
        raise typer.Exit(code=2)
    try:
        definition = monitors.load_monitor(monitor, project_path)
        pipeline = _run_records_setup(project_path, definition.pipeline)
        entry = monitors.silence(pipeline, definition, None if clear else hours, reason)
    except monitors.MonitorError as error:
        print(f'[red]{_e(error)}[/red]')
        raise typer.Exit(code=2)
    if entry is None:
        typer.echo(f'Monitor {monitor} notifies again.')
    else:
        typer.echo(f'Monitor {monitor} is silenced until {entry["until"]}.')


@app.command('partitions')
def partitions_command(
    project_path: str = typer.Argument(..., help='path of the MageML project.'),
    pipeline_uuid: str = typer.Argument(..., help='uuid of the partitioned pipeline.'),
    state: Union[str, None] = typer.Option(
        None, help='only partitions in this state: missing, queued, running, failed, stale, '
        'done.',
    ),
    run: Union[str, None] = typer.Option(
        None, help='queue runs of the missing, stale or failed partitions, or of a list '
        '(comma-separated).',
    ),
    accept_code: Union[str, None] = typer.Option(
        None, '--accept-code', help='mark these stale partitions (stale, or a comma-separated '
        'list) done with the current code, without running them.',
    ),
):
    """
    Show the state of a pipeline's partitions, and run or accept them (ADR-0039): a
    partition is missing, queued, running, failed, stale (its code, or a declared upstream
    pipeline's same partition, changed after it ran) or done.
    """
    def choice(text):
        return text if text in ('missing', 'stale', 'failed') else [
            v.strip() for v in text.split(',') if v.strip()]

    project_path = os.path.realpath(project_path)
    # The project first: importing the models binds the database of the project set then.
    pipeline = _run_records_setup(project_path, pipeline_uuid)
    from mage_ai.orchestration import partition_state

    # The run history as this version needs it (pipeline_run.partition): a project may have
    # no server or scheduler that migrated it yet.
    from mage_ai.orchestration.db.database_manager import database_manager
    from mage_ai.orchestration.partition_runs import run_selected
    from mage_ai.orchestration.partitions import PartitionError

    database_manager.run_migrations(log_level=logging.WARNING)
    try:
        if run:
            result = run_selected(pipeline, choice(run))
            typer.echo(f'Queued {len(result["created"])} partition run(s); '
                       f'{len(result["active"])} already had one.')
        if accept_code:
            values = partition_state.select(pipeline, choice(accept_code))
            partition_state.accept_code(pipeline, values)
            typer.echo(f'Accepted the current code for {len(values)} partition(s).')
        found = partition_state.states(pipeline)
    except PartitionError as error:
        print(f'[red]{_e(error)}[/red]')
        raise typer.Exit(code=2)
    counts = ', '.join(f'{n} {s}' for s, n in found['counts'].items() if n)
    typer.echo(f'{pipeline_uuid}: {found["total"]} partitions of {found["key"]} '
               f'({counts or "none yet"}).')
    for row in found['partitions']:
        if state and row['state'] != state:
            continue
        why = '; '.join(
            'code changed' if r['kind'] == 'code' else f'{r["pipeline"]} ran again'
            for r in row['stale_because']
        )
        run_id = f'  run {row["run_id"]}' if row['run_id'] else ''
        typer.echo(f'  {row["partition"]}  {row["state"]}{run_id}' + (f'  ({why})' if why else ''))


PREVIEW_KEYS_DEFAULT = typer.Option(
    [], '--key', help='a block\'s key columns, as block=column,column; repeatable.',
)


@app.command('preview')
def preview_change(
    project_path: str = typer.Argument(..., help='path of the MageML project.'),
    pipeline_uuid: str = typer.Argument(..., help='uuid of the pipeline.'),
    run_id: Union[int, None] = typer.Option(
        None, '--run', help='the completed run to compare with; the latest by default.',
    ),
    key: List[str] = PREVIEW_KEYS_DEFAULT,
    as_json: bool = typer.Option(False, '--json', help='print the preview as JSON.'),
):
    """
    Preview what the pipeline's current code does to its data: the blocks that changed
    since a completed run, and those after them, run again on that run's stored inputs, and
    their outputs are compared with the run's (rows added, removed and changed by key).
    Exporters and sensors never run; SQL blocks on PostgreSQL or DuckDB write to a preview
    schema, never their own tables; so nothing reaches a destination.
    """
    from mage_ai.orchestration import previews

    project_path = os.path.realpath(project_path)
    pipeline = _run_records_setup(project_path, pipeline_uuid)
    keys = {}
    for text in key:
        block, _, columns = text.partition('=')
        if not block or not columns:
            print(f'[red]--key {text}: use block=column,column.[/red]')
            raise typer.Exit(code=2)
        keys[block] = [c.strip() for c in columns.split(',') if c.strip()]
    baseline = _pipeline_run(pipeline, run_id) if run_id is not None else None
    try:
        created = previews.create(pipeline, baseline, keys)
    except previews.PreviewError as error:
        print(f'[red]{_e(error)}[/red]')
        raise typer.Exit(code=2)
    result = previews.run(pipeline, created['id'], log=lambda line: typer.echo(line, err=True))
    if as_json:
        typer.echo(json.dumps(result, indent=2, default=str))
    else:
        typer.echo(previews.format_preview(result))
    if result['state'] != 'done' or any(b['status'] == 'failed' for b in result['blocks']):
        raise typer.Exit(code=1)


def _approvals_setup(project_path: str):
    import logging

    from mage_ai.settings.repo import set_repo_path

    project_path = os.path.realpath(project_path)
    if not os.path.isfile(os.path.join(project_path, 'metadata.yaml')):
        print(f'[red]{_e(project_path)} is not a MageML project.[/red]')
        raise typer.Exit(code=2)
    set_repo_path(project_path)
    add_project_to_sys_path(project_path)

    from mage_ai.orchestration.db import db_connection
    from mage_ai.orchestration.db.database_manager import database_manager

    # A project whose server never started has a database without tables: the commands
    # failed with SQLAlchemy's traceback "no such table: block_run", as `mage triggers` did
    # before I-1035. Its tables, as the server makes them (a no-op when current).
    database_manager.run_migrations(log_level=logging.WARNING)
    db_connection.start_session()
    return project_path


@app.command('approvals')
def approvals_list(
    project_path: str = typer.Argument(..., help='path of the MageML project.'),
    pipeline: Union[str, None] = typer.Option(None, help='only this pipeline\'s runs.'),
):
    """List the block runs that wait for an approval."""
    from mage_ai.orchestration import approvals

    _approvals_setup(project_path)
    waiting = approvals.pending(pipeline)
    if not waiting:
        typer.echo('No block run waits for an approval.')
        return
    for block_run in waiting:
        state = approvals.state(block_run)
        typer.echo(
            f'{block_run.id}: {block_run.pipeline_run.pipeline_uuid} run '
            f'{block_run.pipeline_run_id}, block {block_run.block_uuid}, since '
            f'{state.get("requested_at")}: {state.get("message")}'
        )


@app.command('approve')
def approve(
    project_path: str = typer.Argument(..., help='path of the MageML project.'),
    block_run_id: int = typer.Argument(..., help='the block run that waits (mage approvals).'),
    reject: bool = typer.Option(False, help='reject it instead: the block fails.'),
    comment: str = typer.Option('', help='why, kept with the decision.'),
):
    """Approve a block run that waits for an approval, or reject it with --reject."""
    import getpass

    # The project first: importing the models binds the database of the project set then.
    _approvals_setup(project_path)

    from mage_ai.orchestration import approvals
    from mage_ai.orchestration.db.models.schedules import BlockRun

    block_run = BlockRun.query.filter(BlockRun.id == block_run_id).first()
    if block_run is None:
        print(f'[red]Block run {_e(block_run_id)} does not exist.[/red]')
        raise typer.Exit(code=2)
    try:
        state = approvals.decide(
            block_run, 'reject' if reject else 'approve', getpass.getuser(), comment,
        )
    except approvals.ApprovalError as error:
        print(f'[red]{_e(error)}[/red]')
        raise typer.Exit(code=1)
    typer.echo(f'Block run {block_run_id} {state["status"]} by {state["decided_by"]}.')



@app.command('openapi')
def openapi_document(
    project_path: str = typer.Argument(..., help='path of the MageML project.'),
    pipeline_uuid: str = typer.Argument(..., help='the pipeline whose API triggers it describes.'),
    output: Union[str, None] = typer.Option(None, help='write it to this file, not stdout.'),
    server_url: str = typer.Option('/', help="the server's base URL in the document."),
):
    """Print an OpenAPI 3.1 description of a pipeline's API triggers and typed variables."""
    import json

    # The project first: importing the models binds the database of the project set then.
    project_path = _approvals_setup(project_path)

    from mage_ai.data_preparation.models.pipeline import Pipeline
    from mage_ai.orchestration.db.models.schedules import PipelineSchedule
    from mage_ai.orchestration.run_variables import RunVariableError, openapi

    if pipeline_uuid not in Pipeline.get_all_pipelines(project_path):
        print(f'[red]Pipeline {_e(pipeline_uuid)} is not in project {_e(project_path)}.[/red]')
        raise typer.Exit(code=2)
    pipeline = Pipeline.get(pipeline_uuid, repo_path=project_path)
    schedules = PipelineSchedule.query.filter(
        PipelineSchedule.pipeline_uuid == pipeline_uuid,
    ).order_by(PipelineSchedule.id).all()
    try:
        document = openapi(pipeline, schedules, server_url=server_url)
    except RunVariableError as error:
        print(f'[red]{_e(error)}[/red]')
        raise typer.Exit(code=1)
    text = json.dumps(document, indent=2, default=str)
    if output:
        with open(output, 'w', encoding='utf-8') as file:
            file.write(text + '\n')
        count = len(document['paths'])
        typer.echo(f'Wrote {output}: {count} API trigger{"" if count == 1 else "s"}.')
    else:
        typer.echo(text)


@app.command('run-timeline')
def run_timeline_command(
    project_path: str = typer.Argument(..., help='path of the MageML project.'),
    pipeline_run_id: int = typer.Argument(..., help='the pipeline run.'),
    json_output: bool = typer.Option(False, '--json', help='print the timeline as JSON.'),
):
    """Show how long each block of a run waited, sat in the queue and ran."""
    import json

    # The project first: importing the models binds the database of the project set then.
    project_path = _approvals_setup(project_path)

    from mage_ai.data_preparation.models.pipeline import Pipeline
    from mage_ai.orchestration.db.models.schedules import PipelineRun
    from mage_ai.orchestration.run_timeline import short, summary, timeline

    pipeline_run = PipelineRun.query.filter(PipelineRun.id == pipeline_run_id).first()
    if pipeline_run is None:
        print(f'[red]Pipeline run {_e(pipeline_run_id)} does not exist.[/red]')
        raise typer.Exit(code=2)
    pipeline = None
    if pipeline_run.pipeline_uuid in Pipeline.get_all_pipelines(project_path):
        pipeline = Pipeline.get(pipeline_run.pipeline_uuid, repo_path=project_path)
    record = timeline(pipeline_run, pipeline)
    if json_output:
        typer.echo(json.dumps(record, indent=2))
        return
    typer.echo(summary(record))
    width = max([len(b['block_uuid']) for b in record['blocks']] + [5])
    typer.echo(f'{"block":<{width}}  {"status":<16}{"waited":>10}{"queued":>10}{"ran":>10}')
    for block in record['blocks']:
        line = (
            f'{block["block_uuid"]:<{width}}  {block["status"]:<16}'
            + ''.join(f'{short(block[k]) if block[k] is not None else "":>10}'
                      for k in ('waiting_seconds', 'queued_seconds', 'running_seconds'))
        )
        if block['waiting_reason']:
            line += f'  waited for {block["waiting_reason"]}'
        typer.echo(line.rstrip())

SPARK_ENV_DEFAULT = typer.Option(
    [], '--env', help='a variable the settings read, as NAME=value; repeatable.',
)

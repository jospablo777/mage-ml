"""Checking block fusion and moving a project between instances."""
import json
import logging
import os
from typing import Union

import typer
from rich import print

from mage_ai.cli.app import RUN_RUNTIME_VARS_DEFAULT, _e, app
from mage_ai.cli.utils import parse_runtime_variables
from mage_ai.settings.repo import add_project_to_sys_path


@app.command('verify-fusion')
def verify_fusion(
    project_path: str = typer.Argument(..., help='path of the MageML project.'),
    pipeline_uuid: str = typer.Argument(..., help='uuid of the pipeline.'),
    runtime_vars: Union[str, None] = RUN_RUNTIME_VARS_DEFAULT,
    yes: bool = typer.Option(False, '--yes', '-y', help='run without asking first.'),
    report: Union[str, None] = typer.Option(None, help='also write the result as JSON here.'),
    exact: bool = typer.Option(
        False, help='count floats that differ only by rounding as a difference.',
    ),
):
    """
    Run a pipeline block by block, then with block fusion, and compare every block's
    stored outputs. Names the first block whose output differs. Both runs execute the
    whole pipeline, so exporters write twice.
    """
    from mage_ai.settings.repo import set_repo_path

    project_path = os.path.realpath(project_path)
    set_repo_path(project_path)
    add_project_to_sys_path(project_path)

    from mage_ai.data_preparation.models.pipeline import Pipeline
    from mage_ai.data_preparation.variable_manager import get_global_variables
    from mage_ai.orchestration.db import db_connection
    from mage_ai.orchestration.db.database_manager import database_manager
    from mage_ai.orchestration.fusion_verify import (
        FusionVerificationError,
        format_report,
    )
    from mage_ai.orchestration.fusion_verify import verify_fusion as verify
    from mage_ai.shared.hash import merge_dict

    # Its tables first: in a project whose server never started the run failed with
    # SQLAlchemy's "no such table: pipeline_run" (a no-op when they are current).
    database_manager.run_migrations(log_level=logging.WARNING)
    db_connection.start_session()
    pipeline = Pipeline.get(pipeline_uuid, repo_path=project_path)
    if not yes and not typer.confirm(
        f'This runs {pipeline_uuid} twice, exporters included. Continue?',
    ):
        raise typer.Exit(code=1)
    variables = merge_dict(
        get_global_variables(pipeline_uuid),
        parse_runtime_variables(runtime_vars) if runtime_vars else {},
    )
    try:
        verification = verify(pipeline, variables=variables, exact=exact)
    except FusionVerificationError as error:
        print(f'[red]{_e(error)}[/red]')
        raise typer.Exit(code=2)
    if report:
        with open(report, 'w', encoding='utf-8') as file:
            json.dump(verification.to_dict(), file, indent=2)
    # Plain text: rich would read brackets in values as markup.
    typer.echo(format_report(verification))
    if not verification.passed:
        raise typer.Exit(code=1)


@app.command('project-export')
def project_export(
    project_path: str = typer.Argument(..., help='path of the MageML project.'),
    output: str = typer.Argument(..., help='the zip to write.'),
    pipelines: str = typer.Option('', help='pipelines to export, comma separated; all if empty.'),
):
    """
    Export pipelines as one zip: each pipeline's folder (metadata.yaml, triggers.yaml,
    README), its blocks' files and the data contracts they name, with a manifest.
    io_config.yaml and secrets are not included.
    """
    from mage_ai.data_preparation import project_archive
    from mage_ai.settings.repo import set_repo_path

    project_path = os.path.realpath(project_path)
    set_repo_path(project_path)
    try:
        names = [p.strip() for p in pipelines.split(',') if p.strip()]
        content = project_archive.export(project_path, names or None)
    except project_archive.ArchiveError as error:
        print(f'[red]{_e(error)}[/red]')
        raise typer.Exit(code=2)
    with open(output, 'wb') as file:
        file.write(content)
    typer.echo(f'Wrote {output} ({len(content):,} bytes).')


@app.command('project-import')
def project_import(
    project_path: str = typer.Argument(..., help='path of the MageML project.'),
    archive: str = typer.Argument(..., help='a zip made by mage project-export.'),
    mode: str = typer.Option(
        'skip', help='skip: leave pipelines the project has; replace: overwrite them.'),
    dry_run: bool = typer.Option(False, help='print what would change, and write nothing.'),
):
    """
    Import pipelines exported with mage project-export. Each file is new, the same as the
    project's, or different. With skip, the project's pipelines stay as they are and the
    import stops if it would change a block file the project has.
    """
    from mage_ai.data_preparation import project_archive
    from mage_ai.settings.repo import set_repo_path

    project_path = os.path.realpath(project_path)
    set_repo_path(project_path)
    with open(archive, 'rb') as file:
        content = file.read()
    try:
        planned = project_archive.plan(project_path, content, mode)
        for entry in planned['pipelines']:
            typer.echo(f"{entry['action']:<8} pipeline {entry['uuid']}")
        for entry in planned['files']:
            if entry['action'] != 'keep':
                typer.echo(f"{entry['action']:<8} {entry['path']} ({entry['status']})")
        if dry_run:
            return
        result = project_archive.import_archive(project_path, content, mode)
    except project_archive.ArchiveError as error:
        print(f'[red]{_e(error)}[/red]')
        raise typer.Exit(code=2)
    typer.echo(f"Wrote {len(result['written'])} files.")

"""Exporting pipelines: services, Spark streams, and comparing two exports."""
import json
import os
from typing import List, Union

import typer
from rich import print

from mage_ai.cli.app import PROJECT_HELP, OrderCommands, _e, app
from mage_ai.cli.quality import _run_records_setup

export_app = typer.Typer(
    cls=OrderCommands,
    help='Export pipelines to run without MageML.',
    pretty_exceptions_show_locals=False,
)


app.add_typer(export_app, name='export')


EXPORT_PROJECT_PATH = typer.Argument(..., help=PROJECT_HELP)


EXPORT_PIPELINES = typer.Argument(
    None, help='uuids of the pipelines to export; optional with --service.',
)


EXPORT_INCLUDES = typer.Option(
    [], '--include', '-i',
    help='a project file or folder to put in the image, such as a model the blocks load '
         'by a computed path; repeat for more. Paths named in the blocks are found '
         'without it.',
)


EXPORT_PLATFORM = typer.Option(
    None, '--platform',
    help='platforms to build for with --build, such as linux/amd64,linux/arm64; uses docker '
         'buildx. Several platforms need --push.',
)


EXPORT_PUSH = typer.Option(
    False, '--push',
    help='with --build, push the image to the registry its --tag names, such as '
         'icr.io/team/scoring:1.0 or docker.io/team/scoring:1.0; log in first.',
)


EXPORT_SERVICE = typer.Option(
    None, '--service', '-s',
    help='a service saved in the project (services/<name>/service.yaml, the Services page): '
         'its pipelines, settings and included files.',
)


EXPORT_MODELS = typer.Option(
    [], '--model', '-m',
    help='an MLflow model to embed, NAME=URI (models:/name/3, models:/name@alias, '
         'runs:/<run id>/model); repeat for more. Calls to load_model("name", uri="...") '
         'in the blocks are found without it.',
)


@export_app.command('compare')
def export_compare(
    old: str = typer.Argument(..., help='the earlier export folder.'),
    new: str = typer.Argument(..., help='the later export folder.'),
):
    """
    What changed between two exports of a service: MageML, Python and uv, the packages of
    uv.lock, the models and the files, from their manifest.json. For a change review.
    """
    from mage_ai.pipeline_services import export

    try:
        lines = export.compare(old, new)
    except export.ExportError as error:
        for problem in error.problems:
            print(problem)
        raise typer.Exit(code=1)
    print('\n'.join(lines))


@export_app.command('spark-stream')
def export_spark_stream(
    project_path: str = typer.Argument(..., help=PROJECT_HELP),
    pipeline_uuid: str = typer.Argument(..., help='uuid of the streaming pipeline.'),
    output: str = typer.Argument(..., help='the folder to write.'),
):
    """
    Export a streaming pipeline to run on Spark Structured Streaming without MageML: its
    plan, the runner that starts and watches the query, the worker code and a Dockerfile.
    """
    from mage_ai.pipeline_services import spark_stream

    project_path = os.path.realpath(project_path)
    _run_records_setup(project_path, pipeline_uuid)
    try:
        folder = spark_stream.export(project_path, pipeline_uuid, output)
    except spark_stream.SparkStreamError as error:
        print(f'[red]{_e(error)}[/red]')
        raise typer.Exit(code=2)
    for note in spark_stream.notes(json.loads((folder / 'plan.json').read_text(encoding='utf-8'))):
        typer.echo(note)
    typer.echo(f'Wrote {folder}: build it with docker build; README.md says how to run it.')


@export_app.command('service')
def export_service(
    project_path: str = EXPORT_PROJECT_PATH,
    pipelines: List[str] = EXPORT_PIPELINES,
    out: str = typer.Option(..., '--out', '-o', help='directory for the Docker build context.'),
    name: Union[str, None] = typer.Option(None, help='service name; defaults to the pipeline.'),
    max_runs: Union[int, None] = typer.Option(
        None, help='runs of each pipeline at once; defaults to the pipeline setting or 1.',
    ),
    build: bool = typer.Option(False, help='also build the Docker image.'),
    tag: Union[str, None] = typer.Option(None, help='image tag for --build; defaults to the name.'),
    force: bool = typer.Option(False, help='replace a non-empty output directory.'),
    model: List[str] = EXPORT_MODELS,
    include: List[str] = EXPORT_INCLUDES,
    service: Union[str, None] = EXPORT_SERVICE,
    platform: Union[str, None] = EXPORT_PLATFORM,
    push: bool = EXPORT_PUSH,
):
    """
    Export pipelines as a standalone Docker service: an HTTP API, schedules, run history
    and logs, without MageML. Writes a build context with a Dockerfile, compose.yaml and a
    README that shows how to run and call it.
    """
    from mage_ai.pipeline_services import definitions, export
    from mage_ai.pipeline_services.exports import EXPORT_LIMITS, model_registry
    from mage_ai.settings.mlflow_address import user_tracking_uri

    registry = None
    if service:
        try:
            saved = definitions.load_definition(project_path, service)
        except definitions.DefinitionError as error:
            typer.echo(str(error), err=True)
            raise typer.Exit(code=1)
        pipelines = list(dict.fromkeys([*saved['pipelines'], *(pipelines or [])]))
        name = name or service
        max_runs = max_runs or saved['max_runs']
        include = [*saved['include'], *include]
        model = [*[f"{m['name']}={m['uri']}" for m in saved['models']], *model]
        # MLFLOW_TRACKING_URI in the environment wins, so CI can reach the registry its way.
        if not user_tracking_uri():
            registry = saved['model_registry']
    if not pipelines:
        typer.echo('Name the pipelines to export, or a saved service with --service.', err=True)
        raise typer.Exit(code=1)
    try:
        with model_registry(registry, EXPORT_LIMITS):
            captured = export.capture(
                project_path, pipelines, name=name, max_concurrent_runs=max_runs,
                models=model, includes=include,
            )
            out_dir = export.write(captured, out, force=force)
    except export.ExportError as error:
        typer.echo('The pipelines cannot be exported:', err=True)
        for problem in error.problems:
            typer.echo(f'  - {problem}', err=True)
        raise typer.Exit(code=1)
    typer.echo(export.report(captured))
    typer.echo(f'Build context: {out_dir}')
    if push and not build:
        typer.echo('--push needs --build.', err=True)
        raise typer.Exit(code=1)
    if build:
        image = tag or captured.name
        platforms = (platform or '').split(',') if platform else None
        try:
            export.build_image(out_dir, image, platforms=platforms, push=push)
        except export.ExportError as error:
            typer.echo(error.problems[0], err=True)
            raise typer.Exit(code=1)
        _echo_image_size(project_path, captured.name, image, out_dir)
        if push:
            typer.echo(f'Image {image} is pushed. Run it with:')
        else:
            typer.echo(f'Image {image} is built. Run it with:')
        typer.echo(f'  docker run --rm -p 8080:8080 -e MAGE_SERVICE_TOKEN=change-me {image}')
    else:
        typer.echo(f'Build the image with: docker build -t {captured.name} {out_dir}')


def _echo_image_size(project: str, name: str, image: str, directory) -> None:
    """Prints what a built image weighs by part, and keeps it for the Services page."""
    from pathlib import Path

    from mage_ai.pipeline_services import export
    from mage_ai.pipeline_services.exports import image_builds, record_build

    size = record_build(project, name, image, Path(directory))
    if size is not None:
        builds = image_builds(project, name)
        previous = builds[1] if len(builds) >= 2 else None
        typer.echo('\n'.join(export.describe_image_size(size, previous)))

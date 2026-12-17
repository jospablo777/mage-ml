"""Running a stream on Spark Structured Streaming over Spark Connect."""
import os
from typing import List

import typer
from rich import print

from mage_ai.cli.app import _e, app
from mage_ai.cli.quality import SPARK_ENV_DEFAULT, _run_records_setup


@app.command('spark-stream')
def spark_stream_run(
    project_path: str = typer.Argument(..., help='path of the MageML project.'),
    pipeline_uuid: str = typer.Argument(..., help='uuid of the streaming pipeline.'),
    remote: str = typer.Option(..., '--remote', help='the Spark Connect server, sc://host:15002.'),
    checkpoint: str = typer.Option(
        ..., '--checkpoint', help='where Spark keeps the positions: a durable path it writes.',
    ),
    env: List[str] = SPARK_ENV_DEFAULT,
    check: bool = typer.Option(False, '--check', help='say what differs, then stop.'),
    every: float = typer.Option(10, '--every', help='seconds between progress lines.'),
):
    """
    Run a streaming pipeline on Spark Structured Streaming over Spark Connect: its Kafka
    source, Python stream blocks (by the engine's own worker code) and Kafka sink. Positions
    live in the checkpoint. Prints the query's progress until it fails or Ctrl-C stops it.
    """
    project_path = os.path.realpath(project_path)
    environ = dict(os.environ)
    for text in env:
        name, equals, value = text.partition('=')
        if not name or not equals:
            print(f'[red]--env {_e(text)}: use NAME=value.[/red]')
            raise typer.Exit(code=2)
        environ[name] = value
    run_on_spark(project_path, pipeline_uuid, remote, checkpoint, environ, check=check,
                 every=every)


def run_on_spark(project_path: str, pipeline_uuid: str, remote: str, checkpoint: str,
                 environ: dict, check: bool = False, every: float = 10) -> None:
    """Checks the stream for Spark, then runs it until it fails or Ctrl-C stops it."""
    import signal
    import threading

    from mage_ai.pipeline_services import spark_stream
    from mage_ai.pipeline_services.runtime import spark_runner

    _run_records_setup(project_path, pipeline_uuid)
    try:
        stream = spark_stream.plan(project_path, pipeline_uuid)
        spark_stream.check(stream, environ)
    except spark_stream.SparkStreamError as error:
        print(f'[red]{_e(error)}[/red]')
        raise typer.Exit(code=2)
    for note in spark_stream.notes(stream):
        typer.echo(note)
    if check:
        typer.echo(f'{pipeline_uuid} can run on Spark.')
        return
    stop = threading.Event()
    signal.signal(signal.SIGINT, lambda *_: stop.set())
    try:
        code = spark_runner.run(stream, remote, checkpoint, environ=environ, every=every,
                                log=typer.echo, stop=stop)
    except spark_stream.SparkStreamError as error:
        print(f'[red]{_e(error)}[/red]')
        raise typer.Exit(code=2)
    if code:
        raise typer.Exit(code=code)

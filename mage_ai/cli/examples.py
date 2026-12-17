"""Example pipelines and the services and data they run against."""
import os
from typing import Union

import typer
from rich import print

from mage_ai.cli.app import OrderCommands, _e, app, require_project

examples_app = typer.Typer(
    cls=OrderCommands,
    help='Write the example datasets of the tutorials into a project.',
    pretty_exceptions_show_locals=False,
)


app.add_typer(examples_app, name='examples')


@examples_app.command('retail')
def examples_retail(
    project_path: str = typer.Argument('.', help='path of the MageML project.'),
):
    """
    Write a shop's customers and a year of orders into <project>/data/shop as Parquet, for
    the retail tutorials in Python, R, Rust and SQL.
    """
    from mage_ai.examples import retail

    try:
        written = retail.write(os.path.realpath(project_path))
    except FileNotFoundError as error:
        print(f'[red]{_e(error)}[/red]')
        raise typer.Exit(code=1)
    print(
        f'Wrote {written.customers:,} customers and {written.orders:,} order rows '
        f'({written.duplicates:,} of them duplicated) to {_e(written.folder)}.'
    )


@examples_app.command('streams')
def examples_streams():
    """The stream examples there are, and what each teaches."""
    from mage_ai.examples import streams

    for name, example in streams.EXAMPLES.items():
        print(f'[bold]{name}[/bold]  {_e(example.title)}: {_e(example.teaches)}')


@examples_app.command('stream')
def examples_stream(
    name: str = typer.Argument(..., help='the example; mage examples streams lists them.'),
    project_path: str = typer.Argument('.', help='path of the MageML project.'),
    pipeline: Union[str, None] = typer.Option(None, help='the pipeline name; <name>_stream.'),
):
    """Write a stream example into a project: its pipeline, files and a sample."""
    from mage_ai.examples import streams
    from mage_ai.settings.repo import set_repo_path

    project_path = require_project(project_path)
    # Block files resolve against the project in use: without it they went to the current
    # folder's, which failed for a project elsewhere (I-203).
    set_repo_path(project_path)
    try:
        written = streams.write(project_path, name, pipeline)
    except streams.ExampleError as error:
        print(f'[red]{_e(error)}[/red]')
        raise typer.Exit(code=1)
    print(f'Wrote the pipeline {written["pipeline"]} with {len(written["blocks"])} blocks and '
          'a sample named example.')
    for path in written['files']:
        print(f'Wrote {_e(path)}.')
    if written['variables']:
        print(f'Set {", ".join(written["variables"])}, then send messages with: mage '
              f'examples generate {name} --rate 50')


@examples_app.command('generate')
def examples_generate(
    name: str = typer.Argument(..., help='the example; mage examples streams lists them.'),
    rate: float = typer.Option(50, help='messages per second.'),
    seconds: float = typer.Option(60, help='how long to send.'),
    count: Union[int, None] = typer.Option(None, help='send this many, at the rate.'),
    seed: Union[int, None] = typer.Option(None, help='repeat the same messages.'),
    bootstrap: Union[str, None] = typer.Option(None, help='Kafka servers; KAFKA_BOOTSTRAP.'),
    nats_url: Union[str, None] = typer.Option(None, help='the NATS server; NATS_URL.'),
    target: Union[str, None] = typer.Option(
        None, help='another topic or subject; a folder for the files example.'),
    project: str = typer.Option('.', help='the project, for a webhook example.'),
    pipeline: Union[str, None] = typer.Option(
        None, help='the running pipeline, for a webhook example; <name>_stream.'),
):
    """Send synthetic messages to a stream example's source."""
    from mage_ai.examples import streams

    try:
        sent = streams.generate(name, rate=rate, seconds=seconds, count=count, seed=seed,
                                bootstrap=bootstrap, nats_url=nats_url, target=target,
                                project=os.path.realpath(project), pipeline=pipeline)
    except streams.ExampleError as error:
        print(f'[red]{_e(error)}[/red]')
        raise typer.Exit(code=1)
    kind, where = streams.EXAMPLES[name].target
    print(f'Sent {sent:,} messages to {kind} {target or where}.')


@examples_app.command('amplitude-server')
def examples_amplitude_server(
    port: int = typer.Option(18765, help='the port to answer on.'),
    days: int = typer.Option(7, help='days of events it holds, up to now.'),
    host: str = typer.Option('127.0.0.1', help='the address to answer on.'),
):
    """
    Run a local Amplitude with a demo music app's events, for the Amplitude tutorials:
    the Export, Dashboard REST, Taxonomy, Annotations and Cohorts APIs, and the Batch Event
    Upload API that takes events and user properties, without an account.
    """
    from mage_ai.examples import amplitude

    print('Settings for the Amplitude source, a Python block or io_config.yaml:')
    print(f'  api_key: {amplitude.API_KEY}')
    print(f'  secret_key: {amplitude.SECRET_KEY}')
    print(f'  host: http://{host}:{port}')
    print(f'The Amplitude destination and stream sink send to it with host (url for the '
          f'sink): http://{host}:{port}. Each request it takes is shown here.')
    print('Ctrl+C stops it.')
    amplitude.serve(port=port, days=days, host=host)


@examples_app.command('amplitude-webhook')
def examples_amplitude_webhook(
    pipeline: Union[str, None] = typer.Option(
        None, help='a stream running on the local engine (its Run tab).'),
    project: str = typer.Option('.', help='the project of that stream.'),
    url: Union[str, None] = typer.Option(
        None, help="a service's messages URL: https://<service>/v1/streams/<pipeline>/messages."),
    token: Union[str, None] = typer.Option(
        None, help="the service's ingest token; MAGE_SERVICE_INGEST_TOKEN."),
    count: int = typer.Option(100, help='events to send.'),
    rate: float = typer.Option(10, help='events per second.'),
    retry_share: float = typer.Option(
        0.05, help='share of events sent twice, as Amplitude retries them.'),
):
    """
    Send events to a stream as Amplitude's Webhook destination does: one event per request,
    in Amplitude's event format, some sent again.
    """
    from mage_ai.examples import amplitude

    if pipeline and not url:
        folder = os.path.join(os.path.realpath(project), '.mage', 'dev', pipeline)
        try:
            with open(os.path.join(folder, 'port'), encoding='utf-8') as file:
                port = file.read().strip()
            with open(os.path.join(folder, 'ingest_token'), encoding='utf-8') as file:
                token = token or file.read().strip()
        except FileNotFoundError:
            print(f'[red]{_e(pipeline)} is not running on the local engine: start it from '
                  'its Run tab.[/red]')
            raise typer.Exit(code=1)
        url = f'http://127.0.0.1:{port}/v1/streams/{pipeline}/messages'
    token = token or os.getenv('MAGE_SERVICE_INGEST_TOKEN')
    if not url or not token:
        print('[red]Name a running stream (--pipeline) or a service (--url and --token).[/red]')
        raise typer.Exit(code=1)
    try:
        sent = amplitude.send_webhook_events(url, token, count=count, rate=rate,
                                             retry_share=retry_share)
    except OSError as error:
        print(f'[red]{_e(error)}[/red]')
        raise typer.Exit(code=1)
    print(f"Sent {sent['events']:,} events and {sent['retries']:,} retries to {_e(url)}.")


@examples_app.command('amplitude-kafka')
def examples_amplitude_kafka(
    topic: str = typer.Option('amplitude-events', help='the topic to write.'),
    bootstrap: Union[str, None] = typer.Option(None, help='Kafka servers; KAFKA_BOOTSTRAP.'),
    count: int = typer.Option(100, help='events to write.'),
    rate: float = typer.Option(10, help='events per second.'),
    compression: Union[str, None] = typer.Option(
        None, help='zstd, lz4 or gzip, for the producer batches.'),
):
    """
    Write events to a Kafka topic as Amplitude's Confluent Kafka REST destination does:
    each event as JSON, keyed by user_id.
    """
    from mage_ai.examples import amplitude

    bootstrap = bootstrap or os.getenv('KAFKA_BOOTSTRAP')
    if not bootstrap:
        print('[red]Name the Kafka servers: --bootstrap or KAFKA_BOOTSTRAP.[/red]')
        raise typer.Exit(code=1)
    try:
        sent = amplitude.send_kafka_events(bootstrap, topic, count=count, rate=rate,
                                           compression=compression)
    except Exception as error:
        print(f'[red]{_e(error)}[/red]')
        raise typer.Exit(code=1)
    print(f'Wrote {sent:,} events to {_e(topic)}.')

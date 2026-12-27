"""Feature stores: a Feast registry, training signatures and online/offline skew."""
import json
import os
from typing import Any, Dict, List, Optional

import typer

from mage_ai.cli.app import OrderCommands, app

feature_store_app = typer.Typer(
    cls=OrderCommands,
    help='A Feast feature store: its registry, what a model trained on, and serving skew.',
    pretty_exceptions_show_locals=False,
)
app.add_typer(feature_store_app, name='feature-store')

PROJECT = typer.Argument('.', help='the MageML project.')
REPO = typer.Option(None, '--repo', help='the folder with feature_store.yaml '
                                         '(feature_store.repo in metadata.yaml).')
ENTITY = typer.Option(..., '--entity', help='key=value,value; repeat for composite keys.')
WORKER = typer.Option(None, '--worker', help='the Python worker with Feast '
                                             '(feature_store.worker in metadata.yaml).')


def _fail(error: Exception) -> None:
    typer.echo(str(error), err=True)
    raise typer.Exit(code=2)


@feature_store_app.command('registry')
def registry_command(project: str = PROJECT, repo: Optional[str] = REPO,
                     worker: Optional[str] = WORKER,
                     as_json: bool = typer.Option(False, '--json')):
    """The registry, read with Feast's SDK: its views, services and digest."""
    from mage_ai.feature_stores import parity

    try:
        found = parity.registry(os.path.realpath(project), repo, worker)
    except parity.FeatureStoreError as error:
        _fail(error)
    if as_json:
        typer.echo(json.dumps(found, indent=2))
        return
    typer.echo(f"{found['project']} (Feast {found['feast_version']}), "
               f"registry {found['digest'][:12]}")
    for view in found['feature_views']:
        features = ', '.join(f"{f['name']} {f['dtype']}" for f in view['features'])
        typer.echo(f"  view {view['name']} ({', '.join(view['entities'])}): {features}")
    for view in found['on_demand_feature_views']:
        typer.echo(f"  on demand view {view['name']}: "
                   f"{', '.join(f['name'] for f in view['features'])}")
    for service in found['feature_services']:
        views = ', '.join(p['view'] for p in service['projections'])
        typer.echo(f"  service {service['name']}: {views}")


@feature_store_app.command('signature')
def signature_command(service: str = typer.Argument(..., help='the feature service.'),
                      project: str = PROJECT, repo: Optional[str] = REPO,
                      worker: Optional[str] = WORKER,
                      save: Optional[str] = typer.Option(
                          None, '--save', help='write it to this file, to keep with a model.'),
                      keep: bool = typer.Option(
                          False, '--keep', help='keep it in the project\'s feature_signatures/, '
                          'where the Feature stores page compares with it.')):
    """What a model trained on the feature service depends on, now."""
    from mage_ai.feature_stores import parity, signatures

    try:
        found = parity.signature(parity.registry(os.path.realpath(project), repo, worker),
                                 service)
    except parity.FeatureStoreError as error:
        _fail(error)
    text = json.dumps(found, indent=2)
    if keep:
        kept = signatures.save(os.path.realpath(project), found)
        typer.echo(f"Kept the signature of {service} ({found['digest'][:12]}) in "
                   f"{kept['path']}.")
    if save:
        with open(save, 'w', encoding='utf-8') as file:
            file.write(text + '\n')
        typer.echo(f"Saved the signature of {service} ({found['digest'][:12]}) to {save}.")
    elif not keep:
        typer.echo(text)


@feature_store_app.command('compare')
def compare_command(signature: str = typer.Argument(..., help='a saved signature file.'),
                    project: str = PROJECT, repo: Optional[str] = REPO,
                    worker: Optional[str] = WORKER):
    """What changed in the feature service since the signature was saved; 1 when anything did."""
    from mage_ai.feature_stores import parity

    with open(signature, encoding='utf-8') as file:
        trained = json.load(file)
    try:
        current = parity.signature(parity.registry(os.path.realpath(project), repo, worker),
                                   trained['feature_service'])
    except parity.FeatureStoreError as error:
        _fail(error)
    result = parity.compare(trained, current)
    if result['same']:
        typer.echo(f"{trained['feature_service']} is as the model was trained on it.")
    else:
        typer.echo(f"{trained['feature_service']} changed since the model was trained on it:")
        for line in result['differences']:
            typer.echo(f'  {line}')
    for line in result['notes']:
        typer.echo(line)
    if not result['same']:
        raise typer.Exit(code=1)


def _entity_rows(values: List[str]) -> List[Dict[str, Any]]:
    """--entity driver_id=1001,1002 --entity region=eu,us: one row per position."""
    columns = {}
    for value in values:
        name, _, items = value.partition('=')
        parsed = []
        for item in items.split(','):
            item = item.strip()
            try:
                parsed.append(int(item))
            except ValueError:
                parsed.append(item)
        columns[name.strip()] = parsed
    lengths = {len(v) for v in columns.values()}
    if len(lengths) > 1:
        raise typer.BadParameter('every --entity needs as many values.')
    count = lengths.pop() if lengths else 0
    return [{name: items[i] for name, items in columns.items()} for i in range(count)]


@feature_store_app.command('skew')
def skew_command(service: str = typer.Argument(..., help='the feature service.'),
                 entity: List[str] = ENTITY,
                 project: str = PROJECT, repo: Optional[str] = REPO,
                 worker: Optional[str] = WORKER):
    """The service's values online against the offline store now; 1 when they differ."""
    from mage_ai.feature_stores import parity
    from mage_ai.orchestration.previews import _describe

    try:
        result = parity.skew(os.path.realpath(project), service, _entity_rows(entity),
                             repo, worker)
    except parity.FeatureStoreError as error:
        _fail(error)
    if result['same']:
        typer.echo(f"{service}: online and offline agree for {result['entities']} entities.")
        return
    typer.echo(f"{service}: online differs from offline (offline is before, online now):")
    for line in _describe(result['diff']):
        typer.echo(f'  {line}')
    samples = (result['diff'].get('samples') or {}).get('changed')
    if samples:
        typer.echo(f'  changed: {samples}')
    raise typer.Exit(code=1)


@feature_store_app.command('training-set')
def training_set_command(
    service: str = typer.Argument(..., help='the feature service.'),
    entities: str = typer.Option(..., '--entities',
                                 help='Parquet with the entity keys and event_timestamp.'),
    out: str = typer.Option(..., '--out', help='the training set, Parquet.'),
    project: str = PROJECT, repo: Optional[str] = REPO, worker: Optional[str] = WORKER,
):
    """The service's features point in time, by when each row happened and was written."""
    from mage_ai.feature_stores import parity

    try:
        result = parity.training_set(os.path.realpath(project), service, entities, out,
                                     repo, worker)
    except parity.FeatureStoreError as error:
        _fail(error)
    typer.echo(f"Wrote {result['rows']} rows to {out}.")
    if result.get('on_demand_left_out'):
        typer.echo(f"Without the on demand features {', '.join(result['on_demand_left_out'])}: "
                   'compute them from these columns with the function of their view.')
    if result['rows_leaked']:
        typer.echo(f"Feast's own join gives other values in {result['rows_leaked']} rows, "
                   'from rows written after their time:')
        for column, count in result['leaked'].items():
            typer.echo(f'  {column}: {count}')
    else:
        typer.echo("Feast's own join gives the same values.")
    if result.get('rows_left_out_by_feast'):
        typer.echo(f"Feast's own join leaves out {result['rows_left_out_by_feast']} of these "
                   'rows (no value within the TTL); they are here with NULLs.')
    for name in result['no_written_time']:
        typer.echo(f'{name} has no created timestamp column: its rows count from their event '
                   'time, as in Feast.')

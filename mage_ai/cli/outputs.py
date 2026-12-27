"""
`mage outputs`: what a pipeline's blocks stored, without opening the data folder. Each block
run stores its outputs (output_0, output_1, ...) under the pipeline's variables folder, in
the partition of its run; `list` names them with their type, rows and columns, and `show`
prints one: its columns and types, row count, statistics and first rows, or its value when
it is not a table. Agents and scripts read them with --json.
"""
import json
import os
from typing import Any, Dict, List, Optional

import typer

from mage_ai.cli.app import PROJECT_HELP, ProjectCommands, _e, app
from mage_ai.cli.messages import close_names, error

outputs_app = typer.Typer(
    cls=ProjectCommands, help="List and show the outputs a pipeline's blocks stored.")
app.add_typer(outputs_app, name='outputs')

PROJECT = typer.Argument(..., help=PROJECT_HELP)
PIPELINE = typer.Argument(..., help="the pipeline's UUID.")
BLOCK = typer.Argument(..., help="the block's UUID.")
RUN = typer.Option(None, '--run', help='id of the pipeline run; the latest completed one by '
                   "default, else the editor's outputs.")
JSON_OUTPUT = typer.Option(False, '--json', help='print as JSON.')

TABLE_FILE = 'data.parquet'


def _setup(project_path: str, command: str) -> str:
    from mage_ai.cli.triggers import _setup as setup

    return setup(project_path, command)


def _pipeline(project_path: str, pipeline_uuid: str, command: str):
    from mage_ai.cli.variable_commands import _pipeline as find

    return find(project_path, pipeline_uuid, command)


def _run(pipeline, run_id: Optional[int], command: str):
    """The run whose outputs to read: the one asked for, else the latest completed one, else
    None for the outputs the editor and runs without a partition keep."""
    from mage_ai.orchestration.db.models.schedules import PipelineRun

    if run_id is not None:
        run = PipelineRun.get_by_id(run_id)
        if run is None or run.pipeline_uuid != pipeline.uuid:
            error(f'No run {run_id} of {pipeline.uuid}. mage runs list shows them.', command)
            raise typer.Exit(code=4)
        return run
    return (
        PipelineRun.query.filter(
            PipelineRun.pipeline_uuid == pipeline.uuid,
            PipelineRun.status == PipelineRun.PipelineRunStatus.COMPLETED,
        ).order_by(PipelineRun.id.desc()).first()
    )


def _folder(pipeline, run) -> str:
    """The folder of a run's outputs: its partition, or the variables folder itself for a
    run without one (mage run) and for the editor's outputs."""
    from mage_ai.data_preparation.models.constants import VARIABLE_DIR

    root = os.path.join(pipeline.variable_manager.pipeline_path(pipeline.uuid), VARIABLE_DIR)
    partition = run.execution_partition if run is not None else None
    return os.path.join(root, partition) if partition else root


def _read_json(path: str) -> Any:
    try:
        with open(path, encoding='utf-8') as file:
            return json.load(file)
    except (OSError, ValueError):
        return None


def _describe(path: str) -> Dict[str, Any]:
    """An output folder: its type, and for a table its rows, columns and size."""
    kind = (_read_json(os.path.join(path, 'type.json')) or {}).get('type')
    found: Dict[str, Any] = dict(output=os.path.basename(path), type=kind)
    table = os.path.join(path, TABLE_FILE)
    if os.path.isfile(table):
        import pyarrow.parquet as pq

        metadata = pq.read_metadata(table)
        schema = pq.read_schema(table)
        found.update(
            rows=metadata.num_rows,
            columns=[dict(name=f.name, type=str(f.type)) for f in schema
                     if not f.name.startswith('__index_level')],
            bytes=os.path.getsize(table),
        )
    statistics = _read_json(os.path.join(path, 'statistics.json'))
    if statistics:
        found['statistics'] = statistics
    return found


def _outputs(folder: str, block_uuid: str) -> List[str]:
    block = os.path.join(folder, block_uuid)
    if not os.path.isdir(block):
        return []
    names = [n for n in os.listdir(block) if n.startswith('output_')]
    return sorted((os.path.join(block, n) for n in names),
                  key=lambda p: int(p.rsplit('_', 1)[1]) if p.rsplit('_', 1)[1].isdigit() else 0)


def _which(run) -> str:
    return f'run {run.id}' if run is not None else "the editor's outputs"


@outputs_app.command('list')
def list_outputs(
    project_path: str = PROJECT,
    pipeline_uuid: str = PIPELINE,
    run_id: Optional[int] = RUN,
    as_json: bool = JSON_OUTPUT,
):
    """
    List each block's stored outputs for a run: type, rows and columns. Run with no outputs
    stored (an exporter that returns nothing) are left out.
    """
    command = 'outputs list'
    project_path = _setup(project_path, command)
    pipeline = _pipeline(project_path, pipeline_uuid, command)
    run = _run(pipeline, run_id, command)
    folder = _folder(pipeline, run)
    found = []
    for uuid in pipeline.blocks_by_uuid:
        for path in _outputs(folder, uuid):
            found.append(dict(block=uuid, **_describe(path)))
    if as_json:
        typer.echo(json.dumps(dict(pipeline=pipeline_uuid,
                                   run=run.id if run is not None else None,
                                   outputs=found), indent=2, default=str))
        return
    if not found:
        typer.echo(f'No stored outputs of {pipeline_uuid} in {_which(run)}.')
        return
    typer.echo(f'Outputs of {pipeline_uuid}, {_which(run)}:')
    width = max(len(f"{o['block']}.{o['output']}") for o in found)
    for o in found:
        name = f"{o['block']}.{o['output']}"
        if 'rows' in o:
            columns = ', '.join(c['name'] for c in o['columns'][:8])
            more = len(o['columns']) - 8
            if more > 0:
                columns += f', and {more} more'
            detail = f"{o['type'] or 'table'}, {o['rows']} rows, {len(o['columns'])} " \
                     f"columns ({columns})"
        else:
            detail = o['type'] or 'stored'
        typer.echo(f'  {name:<{width}}  {_e(detail)}')
    typer.echo(f'mage outputs show <project> {pipeline_uuid} <block> prints one.')


def _geometry_as_text(frame, metadata):
    """
    A GeoParquet output's geometry columns as WKT, such as POINT (-84.09 9.93): they printed
    as the WKB bytes stored in the file.
    """
    raw = (metadata or {}).get(b'geo')
    if not raw:
        return frame
    try:
        import shapely

        columns = list((json.loads(raw).get('columns') or {}).keys())
    except (ImportError, ValueError):
        return frame
    for column in [c for c in columns if c in frame.columns]:
        frame[column] = [
            shapely.from_wkb(value).wkt if isinstance(value, (bytes, bytearray)) else value
            for value in frame[column]
        ]
    return frame


@outputs_app.command('show')
def show_output(
    project_path: str = PROJECT,
    pipeline_uuid: str = PIPELINE,
    block_uuid: str = BLOCK,
    run_id: Optional[int] = RUN,
    output: int = typer.Option(0, '--output', help='which output of the block (0 is the '
                               'first).'),
    rows: int = typer.Option(10, '--rows', help='how many rows of a table to print.'),
    as_json: bool = JSON_OUTPUT,
):
    """
    Show one stored output of a block: a table's columns and types, row count, statistics and
    first rows, or the value of an output that is not a table.
    """
    command = 'outputs show'
    project_path = _setup(project_path, command)
    pipeline = _pipeline(project_path, pipeline_uuid, command)
    if block_uuid not in pipeline.blocks_by_uuid:
        close = close_names(block_uuid, list(pipeline.blocks_by_uuid))
        suggestion = f' Did you mean: {", ".join(close)}?' if close else ''
        error(f'No block {block_uuid} in {pipeline_uuid}.{suggestion}', command)
        raise typer.Exit(code=4)
    run = _run(pipeline, run_id, command)
    path = os.path.join(_folder(pipeline, run), block_uuid, f'output_{output}')
    if not os.path.isdir(path):
        error(f'{block_uuid} has no stored output_{output} in {_which(run)}: it did not run '
              'there, or returned nothing. mage outputs list shows what is stored.', command)
        raise typer.Exit(code=1)
    found = dict(block=block_uuid, run=run.id if run is not None else None, **_describe(path))
    table = os.path.join(path, TABLE_FILE)
    if os.path.isfile(table):
        import pyarrow as pa
        import pyarrow.parquet as pq

        parquet = pq.ParquetFile(table)
        first = next(parquet.iter_batches(batch_size=max(rows, 1)), None)
        # With the file's pandas metadata, a nullable integer prints as one, not as floats.
        frame = None if first is None else pa.Table.from_batches([first]).replace_schema_metadata(
            parquet.schema_arrow.metadata,
        ).to_pandas().head(rows)
        if frame is not None:
            frame = _geometry_as_text(frame, parquet.schema_arrow.metadata)
        if as_json:
            found['head'] = [] if frame is None else json.loads(
                frame.to_json(orient='records', date_format='iso', default_handler=str))
    else:
        partition = run.execution_partition if run is not None else None
        value = pipeline.variable_manager.get_variable(
            pipeline.uuid, block_uuid, f'output_{output}', partition=partition,
        )
        frame = None
        found['value'] = value
    if as_json:
        typer.echo(json.dumps(found, indent=2, default=str, ensure_ascii=False))
        return
    typer.echo(f"{block_uuid}.output_{output} of {pipeline_uuid}, {_which(run)}: "
               f"{found.get('type') or 'stored'}")
    if 'rows' in found:
        typer.echo(f"{found['rows']} rows, {len(found['columns'])} columns, "
                   f"{found['bytes']} bytes as Parquet")
        for column in found['columns']:
            typer.echo(f"  {column['name']}: {column['type']}")
        if frame is not None and len(frame):
            import pandas as pd

            with pd.option_context('display.max_columns', 50, 'display.width', 200):
                typer.echo(_e(frame.to_string(index=False)))
    else:
        text = repr(found['value'])
        typer.echo(_e(text if len(text) <= 4000 else text[:4000] + ' ...'))

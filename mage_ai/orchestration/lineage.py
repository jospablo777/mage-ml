"""
OpenLineage events of MageML's pipeline runs and block runs, as exported services send them
(pipeline_services/service/crates/service/src/lineage.rs), so catalogs (Marquez, DataHub,
OpenMetadata) show the project's pipelines and the data between their blocks.

- A pipeline run is a job named by its pipeline; each attempt of a block run is a job
  `<pipeline>.<block>` whose run has the pipeline run as its parent facet. Each gets START,
  then COMPLETE, FAIL or ABORT.
- A block's output is the dataset `<pipeline>.<block>`, with its columns (a schema facet)
  from its stored Parquet output, and where each comes from in the blocks it reads (a
  column lineage facet, data_preparation/column_lineage.py); its inputs are its upstream
  blocks'.
- Run ids are UUIDs derived from the project and the run's id, so every process names a run
  the same way.

`OPENLINEAGE_URL` (with `OPENLINEAGE_ENDPOINT`, `api/v1/lineage` by default),
`OPENLINEAGE_API_KEY`, `OPENLINEAGE_NAMESPACE` (the project's name by default) and
`OPENLINEAGE_DISABLED` configure it; without a URL nothing starts. Events go out in order from
one thread; a slow or absent backend drops them. A block run's process waits at most 5 s at
its end for its events to go out.
"""
import json
import os
import urllib.request
import uuid
from datetime import datetime, timezone
from typing import Dict, List, Optional

from mage_ai.shared.background_poster import BackgroundPoster, PerProcess

SCHEMA_URL = 'https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/RunEvent'
PARENT_URL = 'https://openlineage.io/spec/facets/1-1-0/ParentRunFacet.json#/$defs/ParentRunFacet'
SCHEMA_FACET_URL = \
    'https://openlineage.io/spec/facets/1-1-1/SchemaDatasetFacet.json#/$defs/SchemaDatasetFacet'
ERROR_FACET_URL = 'https://openlineage.io/spec/facets/1-0-1/ErrorMessageRunFacet.json' \
    '#/$defs/ErrorMessageRunFacet'
COLUMN_LINEAGE_URL = 'https://openlineage.io/spec/facets/1-2-0/ColumnLineageDatasetFacet.json' \
    '#/$defs/ColumnLineageDatasetFacet'
# Column lineage from data (not SQL) reads whole columns: only for outputs up to this size.
COLUMN_LINEAGE_MAX_ROWS = 1_000_000
PRODUCER = 'https://github.com/jospablo777/mage-ml'
QUEUE = 4096
FLUSH_SECONDS = 5
REQUEST_SECONDS = 10


def config() -> Optional[Dict]:
    """The backend the environment names, or None when lineage is off."""
    if (os.getenv('OPENLINEAGE_DISABLED') or '').strip().lower() == 'true':
        return None
    url = (os.getenv('OPENLINEAGE_URL') or '').strip()
    if not url:
        return None
    endpoint = (os.getenv('OPENLINEAGE_ENDPOINT') or 'api/v1/lineage').strip()
    return dict(
        url=f"{url.rstrip('/')}/{endpoint.lstrip('/')}",
        api_key=(os.getenv('OPENLINEAGE_API_KEY') or '').strip() or None,
        namespace=(os.getenv('OPENLINEAGE_NAMESPACE') or '').strip() or None,
    )


class Sender(BackgroundPoster):
    """One thread posting events in order, one per request (as OpenLineage's API takes them)."""

    queue_size = QUEUE
    thread_name = 'mage-lineage'

    def post(self, batch: List[Dict]) -> None:
        headers = {'Content-Type': 'application/json'}
        if self.settings.get('api_key'):
            headers['Authorization'] = f"Bearer {self.settings['api_key']}"
        for event in batch:
            request = urllib.request.Request(
                self.settings['url'], data=json.dumps(event).encode(), headers=headers,
                method='POST',
            )
            with urllib.request.urlopen(request, timeout=REQUEST_SECONDS) as response:
                response.read()

    def failure(self, batch: List[Dict], error: Exception) -> str:
        return f'[Lineage] An event was not sent to {self.settings["url"]}: {error}'


_senders = PerProcess(Sender, FLUSH_SECONDS)


def sender() -> Optional[Sender]:
    """The process's sender; started at the first event (a forked process starts its own)."""
    return _senders.get(config())


def run_id(project: str, kind: str, *parts) -> str:
    return str(uuid.uuid5(uuid.NAMESPACE_URL, f'mageml:{project}:{kind}:' + ':'.join(
        str(p) for p in parts)))


def namespace(project: str) -> str:
    settings = config() or {}
    return settings.get('namespace') or project


def block_dataset(project: str, pipeline: str, block: str) -> Dict:
    return dict(namespace=namespace(project), name=f'{pipeline}.{block}')


def with_schema(dataset: Dict, parquet: Optional[str]) -> Dict:
    """`dataset` with the columns of its stored output, when it is a Parquet file."""
    if not parquet or not os.path.isfile(parquet):
        return dataset
    try:
        import pyarrow.parquet as pq

        schema = pq.read_schema(parquet)
    except Exception:
        return dataset
    fields = [dict(name=f.name, type=str(f.type)) for f in schema
              if not f.name.startswith('__index_level_')]
    return dict(dataset, facets=dict(schema=dict(
        _producer=PRODUCER, _schemaURL=SCHEMA_FACET_URL, fields=fields,
    )))


def event(
    project: str,
    job: str,
    run: str,
    outcome: Optional[str] = None,
    parent: Optional[tuple] = None,
    error: Optional[str] = None,
    inputs: List[Dict] = None,
    outputs: List[Dict] = None,
) -> Dict:
    """A run event: START when `outcome` is None, else COMPLETE, FAIL or ABORT."""
    facets = {}
    if parent:
        parent_run, parent_job = parent
        facets['parent'] = dict(
            _producer=PRODUCER, _schemaURL=PARENT_URL,
            run=dict(runId=parent_run), job=dict(namespace=namespace(project), name=parent_job),
        )
    if error:
        facets['errorMessage'] = dict(
            _producer=PRODUCER, _schemaURL=ERROR_FACET_URL, message=str(error)[:4000],
            programmingLanguage='python',
        )
    return dict(
        eventType=outcome or 'START',
        eventTime=datetime.now(timezone.utc).isoformat().replace('+00:00', 'Z'),
        producer=PRODUCER,
        schemaURL=SCHEMA_URL,
        run=dict(runId=run, facets=facets),
        job=dict(namespace=namespace(project), name=job),
        inputs=inputs or [],
        outputs=outputs or [],
    )


def emit(event_: Dict) -> None:
    target = sender()
    if target is not None:
        target.emit(event_)


def flush(seconds: float = FLUSH_SECONDS) -> None:
    _senders.flush(seconds)


# What a pipeline run's status says in an event.
OUTCOMES = dict(completed='COMPLETE', failed='FAIL', cancelled='ABORT')


def pipeline_run_status(pipeline_run, status) -> None:
    """A pipeline run started or ended: its START, or its COMPLETE, FAIL or ABORT."""
    if config() is None:
        return
    status = str(getattr(status, 'value', status))
    outcome = 'START' if status == 'running' else OUTCOMES.get(status)
    if outcome is None:
        return
    project = _project_name()
    emit(event(
        project, pipeline_run.pipeline_uuid, run_id(project, 'pipeline_run', pipeline_run.id),
        outcome=None if outcome == 'START' else outcome,
    ))


def with_column_lineage(dataset: Dict, project: str,
                        found: Optional[List[Dict]]) -> Dict:
    """
    `dataset` with the columnLineage facet: each column's input fields in the MageML
    datasets it reads, passed as they are (IDENTITY) or made of them (TRANSFORMATION).
    Database tables a SQL block reads are left out: their names here have no namespace.
    """
    fields = {}
    for column in found or []:
        inputs = [
            dict(namespace=namespace(project), name=source['dataset'], field=source['column'],
                 transformations=[dict(
                     type='DIRECT',
                     subtype='IDENTITY' if column['kind'] == 'passed' else 'TRANSFORMATION',
                 )])
            for source in column['sources'] if source.get('dataset')
        ]
        if inputs:
            fields[column['column']] = dict(inputFields=inputs)
    if not fields:
        return dataset
    facets = dict(dataset.get('facets') or {})
    facets['columnLineage'] = dict(_producer=PRODUCER, _schemaURL=COLUMN_LINEAGE_URL,
                                   fields=fields)
    return dict(dataset, facets=facets)


def _project_name() -> str:
    from mage_ai.settings.repo import get_repo_path

    return os.path.basename(os.path.normpath(get_repo_path()))

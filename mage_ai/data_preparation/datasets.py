"""
Datasets (top_5 #1, ADR-0046): block outputs a project names and maintains, with an owner,
a description and how fresh their data must be, kept in datasets.yaml beside the code:

    datasets:
      - id: daily_sales
        name: Daily sales
        description: Revenue per store and day.
        owner: ana@example.com
        pipeline: sales_daily
        block: aggregate_sales
        output: output_0          # the default
        time_column: day          # optional: the data's own time, for freshness
        max_age: 1d               # optional: 30m, 6h, 1d, 7d
        columns:                  # optional: tags of columns (column_tags.py)
          email: [pii]

Each dataset's status comes from what MageML records, read without scanning its rows: the
latest completed run of its block (published), the stored output's footer (rows, columns,
and the time column's largest value: data through), whether the block's latest run failed,
and its monitors. Freshness compares the data's time with max_age (the publication time
when there is no time column, and says so); the states stay apart: data can be fresh and
its checks failing.

Dependencies: a dataset depends on the registered datasets its block reads, through the
blocks between them, and on those of the pipelines that feed its pipeline
(pipeline_dependencies.py).

Alerts: the scheduler checks the datasets with a max_age every CHECK_EVERY_SECONDS
(watch_freshness) and sends the pipeline's notifications once when one goes stale and once
when it is fresh again; what was last seen is kept in the variables folder.
"""
import json
import os
import re
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Dict, List, Optional

import yaml

FILE = 'datasets.yaml'
ID = re.compile(r'^[a-z][a-z0-9_]{0,63}$')
AGE = re.compile(r'^\s*(\d+)\s*([mhdw])\s*$')
UNITS = dict(m='minutes', h='hours', d='days', w='weeks')
FIELDS = ('id', 'name', 'description', 'owner', 'pipeline', 'block', 'output', 'time_column',
          'max_age', 'columns')
CHECK_EVERY_SECONDS = 300
ALERTS_FILE = 'dataset_alerts.json'


class DatasetError(Exception):
    pass


def _path(repo_path: str) -> str:
    return os.path.join(repo_path, FILE)


def max_age(text: Optional[str]) -> Optional[timedelta]:
    if not text:
        return None
    found = AGE.match(str(text))
    if not found:
        raise DatasetError(f'max_age {text!r}: a number and m, h, d or w, such as 1d.')
    return timedelta(**{UNITS[found[2]]: int(found[1])})


def load(repo_path: str) -> List[Dict[str, Any]]:
    """The registered datasets, as written."""
    path = _path(repo_path)
    if not os.path.isfile(path):
        return []
    try:
        with open(path, encoding='utf-8') as file:
            document = yaml.safe_load(file) or {}
    except yaml.YAMLError as error:
        raise DatasetError(f'{FILE} is not valid YAML: {error}')
    if not isinstance(document, dict):
        raise DatasetError(f'{FILE}: datasets is a list.')
    entries = document.get('datasets') or []
    if not isinstance(entries, list):
        raise DatasetError(f'{FILE}: datasets is a list.')
    for number, entry in enumerate(entries, start=1):
        if not isinstance(entry, dict):
            raise DatasetError(f'{FILE}: dataset {number} is not a mapping.')
        for key in ('id', 'pipeline', 'block'):
            if not entry.get(key):
                raise DatasetError(
                    f"{FILE}: dataset {entry.get('id') or number} has no {key}.",
                )
    return [dict(e, id=str(e['id']), output=e.get('output') or 'output_0') for e in entries]


def _save(repo_path: str, entries: List[Dict[str, Any]]) -> None:
    """
    Writes the datasets into datasets.yaml in place: the file's comments, its other keys
    (tags) and the datasets it already had keep their text; a dataset's fields are set or
    removed one by one. Rewriting the file whole dropped its comments and any key this
    module did not know (I-912).
    """
    from ruamel.yaml import YAML
    from ruamel.yaml.comments import CommentedMap, CommentedSeq

    round_trip = YAML()
    round_trip.preserve_quotes = True
    round_trip.indent(mapping=2, sequence=4, offset=2)
    path = _path(repo_path)
    document = None
    if os.path.isfile(path):
        with open(path, encoding='utf-8') as file:
            document = round_trip.load(file)
    if not isinstance(document, CommentedMap):
        document = CommentedMap()
    existing = document.get('datasets')
    if not isinstance(existing, CommentedSeq):
        existing = CommentedSeq()
    by_id = {str(e.get('id')): e for e in existing if isinstance(e, CommentedMap)}

    saved = CommentedSeq()
    for entry in entries:
        wanted = {k: entry[k] for k in FIELDS if entry.get(k) not in (None, '', {}) and
                  not (k == 'output' and entry[k] == 'output_0')}
        target = by_id.get(str(entry.get('id')))
        if target is None:
            target = CommentedMap()
        for key in [k for k in target if k in FIELDS and k not in wanted]:
            del target[key]
        for key, value in wanted.items():
            if target.get(key) != value:
                target[key] = value
        saved.append(target)
    document['datasets'] = saved
    temporary = f'{path}.tmp'
    with open(temporary, 'w', encoding='utf-8') as file:
        round_trip.dump(document, file)
    os.replace(temporary, path)


def validate(repo_path: str, entry: Dict[str, Any]) -> Dict[str, Any]:
    from mage_ai.data_preparation.models.pipeline import Pipeline

    unknown = sorted(set(entry) - set(FIELDS))
    if unknown:
        raise DatasetError(f'Unknown dataset fields {", ".join(unknown)}.')
    if not ID.match(str(entry.get('id') or '')):
        raise DatasetError('id is lowercase letters, digits and _, starting with a letter.')
    for key in ('pipeline', 'block'):
        if not entry.get(key):
            raise DatasetError(f'A dataset needs its {key}.')
    pipeline = Pipeline.get(entry['pipeline'], repo_path=repo_path, check_if_exists=True)
    if pipeline is None:
        raise DatasetError(f"Pipeline {entry['pipeline']} does not exist.")
    if pipeline.get_block(entry['block']) is None:
        raise DatasetError(f"{entry['pipeline']} has no block {entry['block']}.")
    max_age(entry.get('max_age'))
    from mage_ai.data_preparation import column_tags

    try:
        columns = column_tags.check_columns(entry.get('columns'),
                                            column_tags.definitions(repo_path))
    except column_tags.TagError as error:
        raise DatasetError(str(error))
    return dict(entry, name=entry.get('name') or entry['id'], output=entry.get('output') or
                'output_0', columns=columns or None)


def _locked(repo_path: str):
    """datasets.yaml read, changed and written by one process at a time: two registrations
    at once each read the file and the second write lost the first's dataset (I-917). The
    lock is in .mage, out of git."""
    from mage_ai.shared.file_lock import locked

    return locked(os.path.join(repo_path, '.mage', 'datasets.lock'))


def register(repo_path: str, entry: Dict[str, Any]) -> Dict[str, Any]:
    """Adds or replaces a dataset by id."""
    entry = validate(repo_path, entry)
    with _locked(repo_path):
        return _register(repo_path, entry)


def _register(repo_path: str, entry: Dict[str, Any]) -> Dict[str, Any]:
    current = load(repo_path)
    taken = [e['id'] for e in current if e.get('id') != entry['id'] and
             (e.get('pipeline'), e.get('block'), e.get('output')) ==
             (entry['pipeline'], entry['block'], entry['output'])]
    if taken:
        raise DatasetError(f'That output is the dataset {taken[0]} already.')
    # A dataset registered again keeps its place in the file.
    if any(e.get('id') == entry['id'] for e in current):
        entries = [entry if e.get('id') == entry['id'] else e for e in current]
    else:
        entries = current + [entry]
    _save(repo_path, entries)
    return entry


def unregister(repo_path: str, dataset_id: str) -> None:
    with _locked(repo_path):
        entries = load(repo_path)
        if not any(e.get('id') == dataset_id for e in entries):
            raise DatasetError('Unknown dataset.')
        _save(repo_path, [e for e in entries if e.get('id') != dataset_id])


def suggestions(repo_path: str) -> List[Dict[str, Any]]:
    """Global data products' outputs not registered yet, as drafts to register."""
    from mage_ai.data_preparation.models.global_data_product import GlobalDataProduct

    registered = {(e.get('pipeline'), e.get('block')) for e in load(repo_path)}
    drafts = []
    for product in GlobalDataProduct.load_all(repo_path=repo_path):
        object_type = str(getattr(product.object_type, 'value', product.object_type))
        if object_type != 'pipeline':
            continue
        for block_uuid in (product.settings or {}):
            if (product.object_uuid, block_uuid) in registered:
                continue
            drafts.append(dict(
                id=re.sub(r'[^a-z0-9_]+', '_', f'{product.uuid}_{block_uuid}'.lower())[:64],
                name=f'{product.uuid}: {block_uuid}',
                pipeline=product.object_uuid,
                block=block_uuid,
                source=f'global data product {product.uuid}',
            ))
    return drafts


def _latest_runs(pipeline_uuid: str, block_uuid: str, limit: int = 10):
    from mage_ai.orchestration.db.models.schedules import BlockRun, PipelineRun

    return (
        BlockRun.query.join(PipelineRun, PipelineRun.id == BlockRun.pipeline_run_id)
        .filter(PipelineRun.pipeline_uuid == pipeline_uuid, BlockRun.block_uuid == block_uuid)
        .order_by(BlockRun.id.desc())
        .limit(limit)
        .all()
    )


def _status(block_run) -> str:
    return str(getattr(block_run.status, 'value', block_run.status))


def _footer(pipeline, entry: Dict[str, Any], block_run) -> Optional[Dict[str, Any]]:
    """Rows, columns and the time column's largest value, from the Parquet footer."""
    import pyarrow.parquet as pq

    variable = pipeline.variable_manager.get_variable_object(
        entry['pipeline'], entry['block'], entry['output'],
        partition=block_run.pipeline_run.execution_partition,
    )
    path = os.path.join(variable.variable_path, 'data.parquet')
    if not os.path.isfile(path):
        return None
    metadata = pq.read_metadata(path)
    schema = metadata.schema.to_arrow_schema()
    columns = [dict(name=f.name, type=str(f.type)) for f in schema if not
               f.name.startswith('__index_level_')]
    through = None
    column = entry.get('time_column')
    if column and column in schema.names:
        index = schema.get_field_index(column)
        values = []
        for group in range(metadata.num_row_groups):
            statistics = metadata.row_group(group).column(index).statistics
            if statistics is not None and statistics.has_min_max:
                values.append(statistics.max)
        if values:
            through = max(values)
    return dict(rows=metadata.num_rows, columns=columns, through=through)


def _as_time(value: Any) -> Optional[datetime]:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=timezone.utc)
    if hasattr(value, 'isoformat') and not isinstance(value, str):
        # A date: its end.
        return datetime(value.year, value.month, value.day, tzinfo=timezone.utc) + \
            timedelta(days=1)
    try:
        parsed = datetime.fromisoformat(str(value))
    except ValueError:
        return None
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)


def freshness(entry: Dict[str, Any], published: Optional[datetime],
              through: Optional[datetime], now: Optional[datetime] = None) -> Dict[str, Any]:
    """fresh, stale or unknown, with what it is measured on and why."""
    now = now or datetime.now(timezone.utc)
    limit = max_age(entry.get('max_age'))
    if limit is None:
        return dict(state='unknown', reason='No max_age is set.')
    measured, basis = (through, 'data') if entry.get('time_column') else (published, 'published')
    if measured is None:
        return dict(state='unknown', basis=basis, reason=(
            f"The output has no {entry['time_column']} values." if basis == 'data' else
            'The block has not completed a run.'
        ))
    if measured > now + timedelta(minutes=5):
        return dict(state='unknown', basis=basis, reason='Its time is in the future.')
    age = now - measured
    return dict(
        state='fresh' if age <= limit else 'stale', basis=basis,
        age_seconds=int(age.total_seconds()), max_age=entry['max_age'],
    )


def status(repo_path: str, entry: Dict[str, Any],
           now: Optional[datetime] = None) -> Dict[str, Any]:
    """The dataset as it is now: published run, rows, columns, data through, freshness and
    checks."""
    from mage_ai.data_preparation.models.pipeline import Pipeline

    try:
        pipeline = Pipeline.get(entry['pipeline'], repo_path=repo_path, check_if_exists=True)
    except Exception:
        pipeline = None
    runs = _latest_runs(entry['pipeline'], entry['block'])
    completed = next((r for r in runs if _status(r) == 'completed'), None)
    latest = runs[0] if runs else None
    footer = None
    if completed is not None and pipeline is not None:
        try:
            footer = _footer(pipeline, entry, completed)
        except Exception:
            footer = None
    published = _as_time(getattr(completed, 'completed_at', None))
    through = _as_time((footer or {}).get('through'))
    fresh = freshness(entry, published, through, now)
    if through is None and (footer or {}).get('through') is not None and entry.get('max_age'):
        fresh = dict(state='unknown', basis='data',
                     reason=f"{entry['time_column']} is not a date or a time.")
    failing = []
    if pipeline is None:
        failing.append(f"its pipeline {entry['pipeline']} does not exist")
    elif pipeline.get_block(entry['block']) is None:
        failing.append(f"its block {entry['block']} is not in {entry['pipeline']}")
    if latest is not None and _status(latest) == 'failed':
        failing.append(f'its latest run failed (run {latest.pipeline_run_id})')
    for monitor in ((getattr(completed, 'metrics', None) or {}).get('monitors') or []):
        if monitor.get('result') in ('fail', 'error'):
            failing.append(f"monitor {monitor.get('monitor')} {monitor.get('result')}ed")
    return dict(
        published_at=published.isoformat() if published else None,
        block_run_id=completed.id if completed else None,
        pipeline_run_id=completed.pipeline_run_id if completed else None,
        rows=(footer or {}).get('rows'),
        columns=(footer or {}).get('columns'),
        data_through=through.isoformat() if through else None,
        freshness=fresh,
        checks=dict(state='failing' if failing else ('passing' if completed else 'unknown'),
                    failing=failing),
        runs=[dict(block_run_id=r.id, pipeline_run_id=r.pipeline_run_id, status=_status(r),
                   at=(_as_time(r.completed_at or r.updated_at) or datetime.now(timezone.utc))
                   .isoformat())
              for r in runs],
    )


def column_lineage(repo_path: str, entry: Dict[str, Any]) -> Optional[List[Dict[str, Any]]]:
    """
    Where each column of the published output comes from (column_lineage.py): from its
    block's query, or verified on the run's stored data. None without a published output.
    """
    from mage_ai.data_preparation import column_lineage as lineage
    from mage_ai.data_preparation.models.pipeline import Pipeline

    completed = next((r for r in _latest_runs(entry['pipeline'], entry['block'])
                      if _status(r) == 'completed'), None)
    if completed is None:
        return None
    try:
        pipeline = Pipeline.get(entry['pipeline'], repo_path=repo_path, check_if_exists=True)
        return lineage.columns(pipeline, entry['block'], entry['output'],
                               completed.pipeline_run.execution_partition)
    except Exception:
        return None


def _ancestors(pipeline, block_uuid: str) -> List[str]:
    seen, stack, found = set(), [block_uuid], []
    while stack:
        block = pipeline.get_block(stack.pop())
        for upstream in (block.upstream_blocks or []) if block else []:
            if upstream.uuid not in seen:
                seen.add(upstream.uuid)
                found.append(upstream.uuid)
                stack.append(upstream.uuid)
    return found


def dependencies(repo_path: str, entries: List[Dict[str, Any]],
                 entry: Dict[str, Any]) -> Dict[str, List[Dict[str, str]]]:
    """The registered datasets this one reads (upstream) and those that read it
    (downstream): through its pipeline's blocks, and the pipelines that feed or follow it."""
    from mage_ai.data_preparation.models.pipeline import Pipeline
    from mage_ai.orchestration import pipeline_dependencies

    def ancestors_of(dataset) -> List[str]:
        try:
            pipeline = Pipeline.get(dataset['pipeline'], repo_path=repo_path)
        except Exception:
            # Its pipeline is gone: status says so; it reads nothing.
            return []
        return _ancestors(pipeline, dataset['block'])

    try:
        edges = pipeline_dependencies.build(repo_path)['edges']
    except Exception:
        edges = []
    feeds = {(e['source'], e['target']) for e in edges}
    upstream, downstream = [], []
    mine = ancestors_of(entry)
    for other in entries:
        if other['id'] == entry['id']:
            continue
        if other['pipeline'] == entry['pipeline']:
            if other['block'] in mine:
                upstream.append(dict(id=other['id'], via='block'))
            elif entry['block'] in ancestors_of(other):
                downstream.append(dict(id=other['id'], via='block'))
        elif (other['pipeline'], entry['pipeline']) in feeds:
            upstream.append(dict(id=other['id'], via=f"pipeline {other['pipeline']}"))
        elif (entry['pipeline'], other['pipeline']) in feeds:
            downstream.append(dict(id=other['id'], via=f"pipeline {other['pipeline']}"))
    return dict(upstream=upstream, downstream=downstream)


def search(entries: List[Dict[str, Any]], query: Optional[str]) -> List[Dict[str, Any]]:
    """Datasets whose id, name, description, owner or pipeline contain every word."""
    words = [w for w in (query or '').lower().split() if w]
    found = []
    for entry in entries:
        text = ' '.join(str(entry.get(k) or '') for k in
                        ('id', 'name', 'description', 'owner', 'pipeline', 'block')).lower()
        if all(word in text for word in words):
            found.append(entry)
    return sorted(found, key=lambda e: e['id'])


# Gaps listed at most (the latest), and partitions shown in the strip (the latest).
COVERAGE_GAPS = 50
COVERAGE_STRIP = 120


def coverage(repo_path: str, entry: Dict[str, Any],
             now: Optional[datetime] = None) -> Optional[Dict[str, Any]]:
    """
    For a dataset whose pipeline declares partitions: how many of the expected partitions
    are done, the others as ranges of consecutive partitions in one state (missing, failed,
    stale, queued, running), and the state of the latest ones; none when it declares none.
    """
    from mage_ai.data_preparation.models.pipeline import Pipeline
    from mage_ai.orchestration import partition_state
    from mage_ai.orchestration.partitions import PartitionError

    pipeline = Pipeline.get(entry['pipeline'], repo_path=repo_path, check_if_exists=True)
    try:
        if pipeline is None or pipeline.partition_declaration is None:
            return None
        found = partition_state.states(pipeline, now)
    except PartitionError as error:
        return dict(error=str(error))
    rows = found['partitions']
    gaps = []
    for index, row in enumerate(rows):
        if row['state'] == 'done':
            continue
        last = gaps[-1] if gaps else None
        if last is not None and last['state'] == row['state'] and last['_end'] == index - 1:
            last.update(last=row['partition'], count=last['count'] + 1, _end=index)
        else:
            gaps.append(dict(state=row['state'], first=row['partition'],
                             last=row['partition'], count=1, _end=index))
    for gap in gaps:
        del gap['_end']
    return dict(
        key=found['key'], kind=found['kind'], total=found['total'], counts=found['counts'],
        gaps=gaps[-COVERAGE_GAPS:], gaps_total=len(gaps),
        strip=[dict(partition=r['partition'], state=r['state'])
               for r in rows[-COVERAGE_STRIP:]],
    )


def published_by(entries: List[Dict[str, Any]], pipeline: str,
                 block: Optional[str] = None) -> List[Dict[str, Any]]:
    """The datasets a pipeline's block publishes (any block's, without one)."""
    return sorted((e for e in entries if e.get('pipeline') == pipeline and
                   (block is None or e.get('block') == block)), key=lambda e: e['id'])


def summary(repo_path: str, entry: Dict[str, Any]) -> Dict[str, Any]:
    """A search result: the entry with its status, without its runs. Its column tags are
    column_tags: columns is the output's column list in a dataset's detail."""
    found = status(repo_path, entry)
    tags = entry.get('columns') or {}
    return dict({k: v for k, v in entry.items() if k != 'columns'}, column_tags=tags,
                **{k: v for k, v in found.items() if k not in ('runs', 'columns')})


def sample_rows(repo_path: str, entry: Dict[str, Any], limit: int = 50):
    """The first rows of the published output, as lists of values: for suggesting column
    tags. None without a published output."""
    import pyarrow.parquet as pq

    from mage_ai.data_preparation.models.pipeline import Pipeline

    completed = next((r for r in _latest_runs(entry['pipeline'], entry['block'])
                      if _status(r) == 'completed'), None)
    if completed is None:
        return None
    try:
        pipeline = Pipeline.get(entry['pipeline'], repo_path=repo_path, check_if_exists=True)
        variable = pipeline.variable_manager.get_variable_object(
            entry['pipeline'], entry['block'], entry['output'],
            partition=completed.pipeline_run.execution_partition,
        )
        path = os.path.join(variable.variable_path, 'data.parquet')
        if not os.path.isfile(path):
            return None
        reader = pq.ParquetFile(path)
        batch = next(reader.iter_batches(batch_size=limit), None)
        if batch is None:
            return [], []
        names = [n for n in batch.schema.names if not n.startswith('__index_level_')]
        columns = [batch.column(batch.schema.get_field_index(n)).to_pylist() for n in names]
        return names, [list(row) for row in zip(*columns)]
    except Exception:
        return None


def describe_age(seconds: int) -> str:
    for unit, size in (('day', 86400), ('hour', 3600), ('minute', 60)):
        if seconds >= size:
            count = seconds // size
            return f"{count} {unit}{'s' if count != 1 else ''}"
    return f'{seconds} seconds'


def _alerts_path(repo_path: str) -> str:
    from mage_ai.settings.repo import get_variables_dir

    return os.path.join(get_variables_dir(repo_path=repo_path), ALERTS_FILE)


def _read_alerts(repo_path: str) -> Dict[str, Dict[str, Any]]:
    try:
        with open(_alerts_path(repo_path), encoding='utf-8') as file:
            found = json.load(file)
        return found if isinstance(found, dict) else {}
    except (OSError, ValueError):
        return {}


def _write_alerts(repo_path: str, alerts: Dict[str, Dict[str, Any]]) -> None:
    path = _alerts_path(repo_path)
    os.makedirs(os.path.dirname(path), exist_ok=True)
    temporary = f'{path}.tmp'
    with open(temporary, 'w', encoding='utf-8') as file:
        json.dump(alerts, file, sort_keys=True)
    os.replace(temporary, path)


def watch_freshness(
    repo_path: str,
    notify: Callable[[str, Dict[str, Any], str, Dict[str, Any]], None],
    now: Optional[datetime] = None,
) -> List[Dict[str, Any]]:
    """
    Each dataset with a max_age that went stale, or is fresh again, since the last check:
    `notify(repo_path, entry, 'stale' or 'fresh', status)` once per change. Unknown states
    change nothing. Returns the changes.
    """
    now = now or datetime.now(timezone.utc)
    alerts = _read_alerts(repo_path)
    before_check = json.dumps(alerts, sort_keys=True)
    changes = []
    seen = set()
    for entry in load(repo_path):
        if not entry.get('max_age'):
            continue
        seen.add(entry['id'])
        found = status(repo_path, entry, now)
        state = found['freshness']['state']
        before = (alerts.get(entry['id']) or {}).get('state')
        if state == 'stale' and before != 'stale' or state == 'fresh' and before == 'stale':
            changes.append(dict(entry=entry, change=state, status=found))
        if state in ('fresh', 'stale') and state != before:
            alerts[entry['id']] = dict(state=state, since=now.isoformat())
    for dataset_id in set(alerts) - seen:
        del alerts[dataset_id]
    if json.dumps(alerts, sort_keys=True) != before_check:
        _write_alerts(repo_path, alerts)
    for change in changes:
        notify(repo_path, change['entry'], change['change'], change['status'])
    return changes


def notification(entry: Dict[str, Any], change: str, found: Dict[str, Any]) -> Dict[str, str]:
    """The title, summary and details of a dataset going stale or fresh again."""
    fresh = found['freshness']
    measured = 'data' if fresh.get('basis') == 'data' else 'last publication'
    age = describe_age(int(fresh.get('age_seconds') or 0))
    owner = f" (owner {entry['owner']})" if entry.get('owner') else ''
    if change == 'stale':
        title = f"Dataset stale: {entry['id']}"
        summary = (f"{entry['id']}{owner} is stale: its {measured} is {age} old, "
                   f"{entry['max_age']} allowed.")
    else:
        title = f"Dataset fresh again: {entry['id']}"
        summary = (f"{entry['id']}{owner} is fresh again: its {measured} is {age} old, "
                   f"{entry['max_age']} allowed.")
    published = found.get('published_at')
    details = '\n'.join(line for line in [
        summary,
        f"Pipeline {entry['pipeline']}, block {entry['block']}, output {entry['output']}.",
        f"Last published {published} by run {found.get('pipeline_run_id')}." if published
        else 'No run of the block has completed.',
        f"Data through {found['data_through']}." if found.get('data_through') else None,
    ] if line)
    return dict(title=title, summary=summary, details=details)


def notify_change(repo_path: str, entry: Dict[str, Any], change: str,
                  found: Dict[str, Any]) -> None:
    """Sends the dataset pipeline's notifications (Slack, email, ...) about the change."""
    from mage_ai.data_preparation.models.pipeline import Pipeline
    from mage_ai.orchestration.notification.config import NotificationConfig
    from mage_ai.orchestration.notification.sender import NotificationSender
    from mage_ai.shared.hash import merge_dict

    pipeline = Pipeline.get(entry['pipeline'], repo_path=repo_path, check_if_exists=True)
    if pipeline is None:
        return
    NotificationSender(NotificationConfig.load(config=merge_dict(
        pipeline.repo_config.notification_config, pipeline.notification_config,
    ))).send(**notification(entry, change, found))

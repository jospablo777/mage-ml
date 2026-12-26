"""
Pipelines as manifest entries: batch and stream pipelines, their event time and delivery,
and their triggers.
"""
import ast
import re
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Dict, List, Optional

from mage_ai.shared.flags import flag

from .base import NOTEBOOK_TYPES, Capture, _json_safe
from .blocks import _apply_object_buffers, _block_entry, _event_time
from .connectors import STREAM_SINKS, STREAM_SOURCES, _delivery, _stream_connector
from .stream_blocks import (
    _is_lookup,
    _is_pattern,
    _lookup_entry,
    _pattern_entry,
    _stream_sql_entry,
    _window_entry,
)


def _pipeline_entry(pipeline, project: Path, repo_config, capture_: Capture,
                    problems: List[str], max_runs: Optional[int]) -> Optional[Dict]:
    prefix = f'Pipeline {pipeline.uuid}'
    if str(pipeline.type) in ('streaming', 'PipelineType.STREAMING'):
        return _stream_pipeline_entry(pipeline, project, repo_config, capture_, problems)
    if str(pipeline.type) in ('integration', 'PipelineType.INTEGRATION'):
        return _integration_pipeline_entry(pipeline, project, repo_config, capture_, problems)
    if str(pipeline.type) not in ('python', 'PipelineType.PYTHON'):
        problems.append(
            f'{prefix} is a {pipeline.type} pipeline; services run batch and streaming pipelines.'
        )
        return None
    blocks = []
    conditionals: Dict[str, Dict] = {}
    for block in pipeline.blocks_by_uuid.values():
        entry = _block_entry(pipeline, block, project, repo_config, capture_, problems,
                             conditionals)
        if entry is not None:
            blocks.append(entry)
    # Upstream blocks that were left out (notebook blocks) are not dependencies.
    kept = {b['uuid'] for b in blocks}
    for entry in blocks:
        entry['upstream'] = [u for u in entry['upstream'] if u in kept]
    concurrency = (getattr(pipeline, 'concurrency_config', None) or {})
    limit = max_runs or concurrency.get('pipeline_run_limit_all_triggers') or \
        concurrency.get('pipeline_run_limit') or 1
    pipeline_entry = dict(
        uuid=pipeline.uuid,
        name=pipeline.name or pipeline.uuid,
        description=pipeline.description or None,
        max_concurrent_runs=int(limit),
        variables=_json_safe(getattr(pipeline, 'variables', None) or {}),
        blocks=blocks,
        triggers=_triggers(pipeline, capture_.notes, problems),
    )
    if conditionals:
        pipeline_entry['conditionals'] = list(conditionals.values())
    # The declared run variable types: the service checks and types each API run's
    # variables with them, as MageML does before a run; it took any value before (I-1077).
    types = getattr(pipeline, 'variable_types', None)
    if isinstance(types, dict) and types:
        from mage_ai.orchestration.run_variables import RunVariableError, parse

        try:
            parse(types)
        except RunVariableError as error:
            problems.append(f'Pipeline {pipeline.uuid}: {error}')
        else:
            pipeline_entry['variable_types'] = _json_safe(types)
    return pipeline_entry


def _integration_connector(block, role: str, pipeline, capture_: Capture,
                           problems: List[str]) -> Optional[Dict]:
    """
    A data integration pipeline's source or destination block (`source: postgresql` and its
    `config`): env_var() and mage_secret_var() kept as references the service fills in, as
    for stream connectors. The connector runs on the engine where the engine has it, else as
    its Python program; `singer_runtime: python` in its config asks for the Python program
    (mage-integrations' singer-python extra in the image), `engine` refuses to fall back.
    """
    from mage_ai.data_integrations import singer_runtime

    from .connectors import SECRET_SETTING, _localized, compile_stream_config

    where = f'Pipeline {pipeline.uuid}, {role} {getattr(block, "uuid", None)}'
    if block is None or not Path(block.file_path).is_file():
        problems.append(f'Pipeline {pipeline.uuid} has no {role} block.')
        return None
    path = Path(block.file_path).resolve()
    capture_.stream_files.add(path)
    try:
        settings = compile_stream_config(path.read_text(encoding='utf-8'),
                                         getattr(pipeline, 'variables', None))
    except ValueError as error:
        problems.append(f'{where}: {error}')
        return None
    name = settings.get(role)
    config = settings.get('config') or {}
    if not name or not isinstance(config, dict):
        problems.append(f'{where}: it names no {role}, or its config is not a mapping.')
        return None
    requested = str(config.pop('singer_runtime', '') or '').strip().lower() or None
    on_engine = name in singer_runtime.ENGINE_ONLY.get(role, ())
    if requested not in (None, 'engine', 'python'):
        problems.append(f'{where}: singer_runtime is engine or python, not {requested!r}.')
        return None
    if requested == 'engine' and not on_engine:
        problems.append(f'{where}: the engine has no {name} {role}; leave singer_runtime out '
                        'to run its Python program.')
        return None
    runtime = requested or ('engine' if on_engine else 'python')
    if capture_.local:
        config = _localized(config, block.uuid, capture_, where, problems)
    else:
        for key, value in _flat_settings(config):
            if SECRET_SETTING.search(key.split('.')[-1]) and isinstance(value, (str, int)) \
                    and not isinstance(value, bool) and value not in ('', None):
                problems.append(
                    f"{where}: {key} is written in the file; use \"{{{{ env_var('NAME') }}}}\" "
                    "and set NAME in the service's environment.")
    if runtime == 'python':
        capture_.notes.append(
            f'{where}: {name} runs as its Python program'
            + ('' if requested else ' (the engine has no such connector)')
            + '; the image carries mage-integrations.')
    return dict(name=name, runtime=runtime, config=config)


def _flat_settings(config: Dict, prefix: str = ''):
    """(dotted key, value) for each setting, nested mappings included."""
    for key, value in config.items():
        dotted = f'{prefix}{key}'
        if isinstance(value, dict) and '$parts' not in value:
            yield from _flat_settings(value, f'{dotted}.')
        else:
            yield dotted, value


def _integration_transformers(pipeline, project: Path, repo_config, capture_: Capture,
                               problems: List[str]) -> Optional[List[Dict]]:
    """
    The pipeline's Python transformer blocks, in order: the service runs each on a stream's
    lines in its Python worker, as MageML's server does (records_per_call records a call).
    """
    from mage_ai.data_preparation.models.block.integration.records import (
        records_per_call,
    )

    prefix = f'Pipeline {pipeline.uuid}'
    transformers = []
    failed = False
    for block in pipeline.blocks:
        if str(getattr(block.type, 'value', block.type)) != 'transformer':
            continue
        where = f'{prefix}, block {block.uuid}'
        language = str(getattr(block.language, 'value', block.language))
        if language != 'python':
            problems.append(f'{where} is written in {language}; services run the Python '
                            'transformers of data integration pipelines.')
            failed = True
            continue
        entry = _block_entry(pipeline, block, project, repo_config, capture_, problems, {},
                             stream=True)
        if entry is None:
            failed = True
            continue
        if entry.get('conditions'):
            problems.append(f'{where} has conditions, which data integration transformers '
                            'do not run.')
            failed = True
            continue
        try:
            per_call = records_per_call(block.configuration)
        except ValueError as error:
            problems.append(f'{where}: {error}')
            failed = True
            continue
        transformers.append(dict(
            uuid=entry['uuid'], file=entry['file'], sha256=entry['sha256'],
            per_call=per_call, configuration=entry['configuration'],
        ))
    return None if failed else transformers


def _integration_pipeline_entry(pipeline, project: Path, repo_config, capture_: Capture,
                                problems: List[str]) -> Optional[Dict]:
    """
    A data integration pipeline: its source's streams copied into its destination by the
    service, one stream after another (executor/integration.rs), through its Python
    transformer blocks. Each stream as the pipeline's catalog has it; a stream whose
    selection is off is left out.
    """
    import json

    prefix = f'Pipeline {pipeline.uuid}'
    transformers = _integration_transformers(pipeline, project, repo_config, capture_,
                                             problems)
    source = _integration_connector(pipeline.data_loader, 'source', pipeline, capture_,
                                    problems)
    destination = _integration_connector(pipeline.data_exporter, 'destination', pipeline,
                                         capture_, problems)
    catalog_path = Path(pipeline.catalog_config_path)
    try:
        catalog = json.loads(catalog_path.read_text(encoding='utf-8')).get('catalog') or {}
    except (OSError, ValueError) as error:
        problems.append(f'{prefix}: its catalog {catalog_path} can\'t be read ({error}); '
                        'choose its streams in the pipeline first.')
        return None
    streams = []
    for stream in catalog.get('streams') or []:
        root = next((m.get('metadata') or {} for m in stream.get('metadata') or []
                     if m.get('breadcrumb') == []), {})
        if root.get('selected') is False:
            continue
        streams.append(_json_safe(stream))
    if not streams:
        problems.append(f'{prefix} has no selected stream.')
    if source is None or destination is None or not streams or transformers is None:
        return None
    integration = dict(source=source, destination=destination, streams=streams)
    if transformers:
        integration['transformers'] = transformers
    return dict(
        uuid=pipeline.uuid,
        name=pipeline.name or pipeline.uuid,
        description=pipeline.description or None,
        # A stream's state is the run's: two runs at once would read the same bookmark.
        max_concurrent_runs=1,
        variables=_json_safe(getattr(pipeline, 'variables', None) or {}),
        blocks=[],
        triggers=_triggers(pipeline, capture_.notes, problems),
        integration=integration,
    )


# A transformer that acknowledges, rejects or requeues RabbitMQ messages itself, with the
# channel MageML's Python source hands it in kwargs.
RABBITMQ_SETTLING = re.compile(
    r"""kwargs\s*\[\s*['"]channel['"]\s*\]|kwargs\.get\(\s*['"]channel['"]"""
    r"""|\.basic_(?:ack|nack|reject)\s*\("""
)


def _rabbitmq_settling(transformers, prefix: str, problems: List[str]) -> None:
    """
    MageML's RabbitMQ source hands Python transformers the channel (kwargs['channel']) to
    ack, nack or reject their messages; a service acknowledges each message once every sink
    took it and has no channel to hand over. Such a stream runs on MageML's Python
    executor (MAGE_STREAM_RUNTIME auto), and its export is refused with the reason.
    """
    for block in transformers:
        if str(getattr(block.language, 'value', block.language)) != 'python':
            continue
        try:
            code = Path(block.file_path).read_text(encoding='utf-8')
        except OSError:
            continue
        if RABBITMQ_SETTLING.search(code):
            problems.append(
                f"{prefix}, block {block.uuid} acknowledges or rejects RabbitMQ messages "
                "itself with kwargs['channel']; the engine acknowledges each message once "
                'every sink took it and hands no channel. Remove those calls to run the '
                'stream on the engine.'
            )


def _stream_pipeline_entry(pipeline, project: Path, repo_config, capture_: Capture,
                           problems: List[str]) -> Optional[Dict]:
    """
    A streaming pipeline for the manifest: its YAML source and sinks become the stream's
    connectors, and its Python transformers run on each batch of messages.
    """
    prefix = f'Pipeline {pipeline.uuid}'
    sources, sinks, transformers = [], [], []
    for block in pipeline.blocks_by_uuid.values():
        block_type = str(getattr(block.type, 'value', block.type))
        if block_type in NOTEBOOK_TYPES:
            capture_.notes.append(
                f'{prefix}, block {block.uuid}: a {block_type} block; it is notebook only and '
                'left out.'
            )
        elif block_type == 'data_loader':
            sources.append(block)
        elif block_type == 'data_exporter':
            sinks.append(block)
        elif block_type == 'transformer':
            transformers.append(block)
        else:
            problems.append(
                f'{prefix}, block {block.uuid} is a {block_type} block; a stream has a source, '
                'transformers and sinks.'
            )
    if len(sources) != 1:
        problems.append(f'{prefix} is a stream with {len(sources)} sources; it needs one.')
        return None
    if not sinks:
        problems.append(f'{prefix} is a stream with no sink.')
        return None
    source_block = sources[0]
    source = _stream_connector(source_block, STREAM_SOURCES, 'source', pipeline, capture_,
                               problems)
    if source is not None and source.get('kind') == 'rabbitmq':
        _rabbitmq_settling(transformers, prefix, problems)
    blocks = []
    for block in transformers:
        language = str(getattr(block.language, 'value', block.language))
        if language == 'yaml':
            if _is_lookup(pipeline, block):
                entry = _lookup_entry(pipeline, block, project, prefix, capture_, problems)
            elif _is_pattern(pipeline, block):
                entry = _pattern_entry(pipeline, block, project, prefix, capture_, problems)
            else:
                entry = _window_entry(pipeline, block, project, prefix, capture_, problems)
            if entry is not None:
                entry['upstream'] = [u for u in entry['upstream'] if u != source_block.uuid]
                blocks.append(entry)
            continue
        if language == 'sql':
            entry = _stream_sql_entry(pipeline, block, project, prefix, capture_, problems)
            if entry is not None:
                entry['upstream'] = [u for u in entry['upstream'] if u != source_block.uuid]
                blocks.append(entry)
            continue
        if language not in ('python', 'rust', 'r'):
            problems.append(
                f'{prefix}, block {block.uuid} is written in {language}; services run stream '
                'transformers written in Python, Rust, R or SQL.'
            )
            continue
        entry = _block_entry(pipeline, block, project, repo_config, capture_, problems, {},
                             stream=True)
        if entry is None:
            continue
        if entry.pop('conditions', None):
            problems.append(
                f'{prefix}, block {block.uuid} has conditions, which stream transformers do not '
                'run.'
            )
        tests = _test_functions(block)
        if tests:
            from mage_ai.streaming import samples

            ran = ('run on its samples (mage service test, Run on sample), not on the batches '
                   'of the running stream.')
            if not samples.list_samples(str(project), pipeline.uuid):
                ran = ('run on samples only, and the pipeline has none: they never run. Save '
                       'one in the Samples tab.')
            capture_.notes.append(
                f'{prefix}, block {block.uuid}: its tests ({", ".join(tests)}) {ran}')
        # The source is not a block of the stream: transformers after it are its roots.
        entry['upstream'] = [u for u in entry['upstream'] if u != source_block.uuid]
        blocks.append(entry)
    sink_entries = []
    dead_letters = []
    dead_letter_lookups = [b['uuid'] for b in blocks if b.get('language') == 'lookup'
                           and (b.get('lookup') or {}).get('missing') == 'dead_letter']
    for block in sinks:
        sink = _stream_connector(block, STREAM_SINKS, 'sink', pipeline, capture_, problems)
        if sink is None:
            continue
        if sink.pop('dead_letter', False):
            # Messages that fail go there, whichever block it hangs from.
            for key in ('batch_size', 'timeout_ms', 'buffer_bytes', 'buffer_ms'):
                sink.pop(key, None)
            dead_letters.append(sink)
            continue
        upstream = list(block.upstream_block_uuids or [])
        if len(upstream) != 1:
            problems.append(f'{prefix}, sink {block.uuid} needs one upstream block.')
            continue
        if upstream[0] == source_block.uuid:
            if blocks:
                problems.append(
                    f'{prefix}, sink {block.uuid} writes the source\'s messages next to '
                    'transformers; services do not run that yet. Put a transformer that '
                    'returns its messages before it.'
                )
                continue
        else:
            sink['after'] = upstream[0]
        sink.pop('batch_size', None)
        sink.pop('timeout_ms', None)
        sink_entries.append(sink)
    if dead_letter_lookups and not dead_letters:
        problems.append(
            f'{prefix}: lookup {", ".join(dead_letter_lookups)} sends messages without a row '
            'to dead letters (missing: dead_letter), and the stream has no dead-letter sink: '
            'add one (dead_letter: true on a sink), or set missing to keep or drop.'
        )
    if source is None:
        return None
    batch = dict(
        max_records=int(source.pop('batch_size', None) or 100),
        max_wait_ms=int(source.pop('timeout_ms', None) or 500),
    )
    _apply_object_buffers(prefix, source, sink_entries, batch, capture_)
    retry = getattr(pipeline, 'retry_config', None) or {}
    errors = dict(
        retries=int(retry.get('retries', 3)),
        delay_seconds=float(retry.get('delay', 1)),
        max_delay_seconds=float(retry.get('max_delay', 30)),
    )
    capture_.notes.append(
        f'{prefix} runs from the service\'s start, with no trigger. A batch that still fails '
        f'after {errors["retries"]} retries stops the stream, so no message is dropped; its '
        'position stays where it was. A sink with dead_letter: true takes the messages that '
        'fail on their own instead.'
    )
    if len(dead_letters) > 1:
        problems.append(
            f'{prefix} has {len(dead_letters)} dead-letter sinks '
            f'({", ".join(d["name"] for d in dead_letters)}); a stream has one.'
        )
    elif dead_letters:
        limit = dead_letters[0].pop('stop_after_refused', None)
        if limit is not None:
            # Only when it is set: an engine from before this setting refuses unknown fields.
            errors['stop_after_refused'] = limit
        if dead_letters[0].get('kind') == 'kafka' and not (
            (source.get('config') or {}).get('include_metadata')
        ):
            # A dead letter is the message as it came. One of the source's own fields named
            # data was taken for MageML's envelope, and the rest of the message was lost.
            dead_letters[0]['config'].setdefault('envelope', False)
        errors['dead_letter'] = dead_letters[0]
    if not sink_entries and not problems:
        problems.append(f'{prefix} has only a dead-letter sink; it needs a sink for its messages.')
    stream = dict(source=source, sinks=sink_entries, batch=batch, errors=errors)
    delivery = _delivery(prefix, source, sink_entries, errors.get('dead_letter'),
                         capture_, problems)
    if delivery:
        stream['delivery'] = delivery
    time = _event_time(source_block, pipeline, prefix, bool(dead_letters), problems)
    if time is not None:
        stream['time'] = time
    for entry in blocks:
        # A MATCH_RECOGNIZE block's ORDER BY: the engine matches in event-time order.
        order_by = entry.pop('order_by', None)
        field = (time or {}).get('field')
        if order_by is None:
            continue
        if field is None:
            capture_.notes.append(
                f'{prefix}, block {entry["uuid"]}: ORDER BY {order_by}; the stream\'s event '
                'time is the source\'s timestamp, so matches follow that. Set event_time '
                f'field: {order_by} on the source to order by the field.'
            )
        elif order_by != field:
            problems.append(
                f'{prefix}, block {entry["uuid"]} orders by {order_by}, and the stream\'s '
                f'event time is {field}: a pattern matches in event-time order, so ORDER BY '
                f'{field}.'
            )
    return dict(
        uuid=pipeline.uuid,
        name=pipeline.name or pipeline.uuid,
        description=pipeline.description or None,
        max_concurrent_runs=1,
        variables=_json_safe(getattr(pipeline, 'variables', None) or {}),
        blocks=blocks,
        triggers=[],
        stream=stream,
    )


def _test_functions(block) -> List[str]:
    """The names of a Python block's @test functions."""
    if str(getattr(block.language, 'value', block.language)) != 'python':
        return []
    try:
        tree = ast.parse(Path(block.file_path).read_text(encoding='utf-8'))
    except (OSError, SyntaxError, ValueError):
        return []
    return [node.name for node in tree.body
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
            and any(isinstance(d, ast.Name) and d.id == 'test' for d in node.decorator_list)]


def _start_time(value) -> Optional[str]:
    """
    A trigger's start_time in RFC 3339, which the engine reads. The server also takes a date
    and `2026-01-01 00:00:00`, in UTC when it names no time zone.
    """
    if value in (None, ''):
        return None
    found = value
    if isinstance(found, str):
        try:
            found = datetime.fromisoformat(found.strip().replace('Z', '+00:00'))
        except ValueError:
            pass
    elif isinstance(found, date) and not isinstance(found, datetime):
        found = datetime(found.year, found.month, found.day)
    if not isinstance(found, datetime):
        raise ValueError(f'start_time {value!r} is not a date and time, such as '
                         '2026-01-31 08:00:00.')
    if found.tzinfo is None:
        found = found.replace(tzinfo=timezone.utc)
    return found.isoformat()


def _triggers(pipeline, notes: List[str], problems: List[str]) -> List[Dict]:
    """The pipeline's triggers from triggers.yaml and the database, read only."""
    from mage_ai.data_preparation.models.triggers import (
        build_triggers,
        get_trigger_configs_by_name,
    )

    by_name: Dict[str, Dict] = {}
    try:
        configs = get_trigger_configs_by_name(pipeline.uuid)
        unreadable = []
        built = build_triggers(list(configs.values()), pipeline.uuid, problems=unreadable)
        # An entry that could not be read was left out of the service without a word.
        for _, message in unreadable:
            notes.append(f'{message}; it is not exported.')
        for trigger in built:
            by_name[trigger.name] = dict(
                origin='triggers.yaml',
                schedule_type=str(getattr(trigger.schedule_type, 'value', trigger.schedule_type)),
                schedule_interval=trigger.schedule_interval,
                start_time=trigger.start_time,
                status=str(getattr(trigger.status, 'value', trigger.status)),
                variables=trigger.variables or {},
                settings=trigger.settings or {},
            )
    except Exception as error:
        notes.append(f'Pipeline {pipeline.uuid}: triggers.yaml could not be read: {error}')
    try:
        from mage_ai.orchestration.db import db_connection, metadata_database_exists
        from mage_ai.orchestration.db.models.schedules import PipelineSchedule

        # A project whose server never started has no database, or one without tables: no
        # triggers. Connecting makes SQLite's file, and an export only reads.
        has_table = False
        if metadata_database_exists():
            db_connection.start_session()
            from sqlalchemy import inspect as sqlalchemy_inspect

            has_table = sqlalchemy_inspect(db_connection.session.get_bind()).has_table(
                PipelineSchedule.__tablename__,
            )
        # Only the columns the export uses, which every schema since triggers has: the
        # model's other columns made a database from before their migration (an upgrade,
        # before the server first starts) fail the read, and the app's triggers were left
        # out of the service (L-283).
        schedules = db_connection.session.query(
            PipelineSchedule.name,
            PipelineSchedule.schedule_type,
            PipelineSchedule.schedule_interval,
            PipelineSchedule.start_time,
            PipelineSchedule.status,
            PipelineSchedule.variables,
            PipelineSchedule.settings,
        ).filter(
            PipelineSchedule.pipeline_uuid == pipeline.uuid,
        ).all() if has_table else []
        for schedule in schedules:
            stored = dict(
                origin='database',
                schedule_type=str(getattr(schedule.schedule_type, 'value', schedule.schedule_type)),
                schedule_interval=schedule.schedule_interval,
                start_time=schedule.start_time,
                status=str(getattr(schedule.status, 'value', schedule.status)),
                variables=schedule.variables or {},
                settings=schedule.settings or {},
            )
            existing = by_name.get(schedule.name)
            if existing and (
                existing['schedule_interval'] != stored['schedule_interval']
                or existing['status'] != stored['status']
            ):
                notes.append(
                    f'Pipeline {pipeline.uuid}, trigger {schedule.name}: triggers.yaml and the '
                    'database disagree; the database, which Mage runs, is exported.'
                )
            by_name[schedule.name] = stored
    except Exception as error:
        # A problem, not a note: the export went on with triggers.yaml alone, and the
        # service shipped without the app's triggers, whose schedules then did not run.
        problems.append(
            f'Pipeline {pipeline.uuid}: the trigger database could not be read '
            f'({str(error).splitlines()[0][:300]}), so the triggers made in the app would be '
            'left out of the service. Start the MageML server once to bring its database up '
            "to date, fix the database connection, or move the app's triggers into the "
            "pipeline's triggers.yaml."
        )

    triggers = []
    for trigger_name, trigger in sorted(by_name.items()):
        kind = trigger['schedule_type']
        if kind == 'after_run':
            settings = trigger['settings'] or {}
            triggers.append(dict(
                name=trigger_name,
                kind='after_run',
                schedule=None,
                start_time=None,
                timezone='UTC',
                active=trigger['status'] == 'active',
                variables=_json_safe(trigger['variables']),
                skip_if_previous_running=flag(
                    settings.get('skip_if_previous_running'), False,
                    f'Trigger {trigger_name}: the skip_if_previous_running setting'),
                after_pipeline=settings.get('after_pipeline'),
                after_status=(settings.get('after_status') or 'completed').lower(),
            ))
            continue
        if kind not in ('time', 'api'):
            notes.append(
                f'Pipeline {pipeline.uuid}, trigger {trigger_name}: {kind} triggers are not '
                'exported; call the API instead.'
            )
            continue
        interval = trigger['schedule_interval']
        if kind == 'time' and interval in (None, '', '@always_on'):
            notes.append(
                f'Pipeline {pipeline.uuid}, trigger {trigger_name}: schedule {interval!r} is not '
                'exported.'
            )
            continue
        if kind == 'time' and flag(trigger['settings'].get('landing_time_enabled'), False,
                                   f'Trigger {trigger_name}: the landing_time_enabled setting'):
            notes.append(
                f'Pipeline {pipeline.uuid}, trigger {trigger_name}: its landing time is not '
                'exported; the service starts runs at each interval instead.'
            )
        try:
            start = _start_time(trigger['start_time'])
        except ValueError as error:
            problems.append(f'Pipeline {pipeline.uuid}, trigger {trigger_name}: {error}')
            continue
        triggers.append(dict(
            name=trigger_name,
            kind=kind,
            schedule=interval if kind == 'time' else None,
            start_time=start or None,
            timezone='UTC',
            active=trigger['status'] == 'active',
            variables=_json_safe(trigger['variables']),
            skip_if_previous_running=flag(
                trigger['settings'].get('skip_if_previous_running'), False,
                f'Trigger {trigger_name}: the skip_if_previous_running setting'),
        ))
    return triggers


AFTER_RUN_WORDS = {'completed': 'completes', 'failed': 'fails', 'any': 'ends'}


def describe_trigger(trigger: Dict) -> str:
    """How a trigger starts runs, for people: its schedule, the run it follows, or the API."""
    if trigger['kind'] == 'after_run':
        ending = AFTER_RUN_WORDS.get(trigger.get('after_status') or 'completed', 'completes')
        return f"after {trigger['after_pipeline']} {ending}"
    return trigger.get('schedule') or 'api'

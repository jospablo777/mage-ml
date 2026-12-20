"""
Compiling a unit, compilations in the background, and requests from editors and active
pipelines.
"""
import logging
import threading
import time
import traceback
from typing import Dict, Optional

from .base import (
    DEBOUNCE_SECONDS,
    Compilation,
    Unit,
    _code,
    _compilations,
    _lock,
    _timers,
    _unit_environment,
    compiled_blocks,
    units_for,
)
from .python_checks import _check_python
from .r_checks import _check_r
from .records import (
    _read_record,
    _save_record,
    environment_fingerprint,
    fingerprint,
    last_compiled,
)
from .summary import summary_for


def _compile_unit(pipeline, unit: Unit) -> None:
    from mage_ai.data_preparation.models.block.rust import build as rust_build

    if unit.kind == 'python_check':
        _check_python(pipeline, unit)
    elif unit.kind == 'r_check':
        _check_r(pipeline, unit)
    elif unit.kind == 'rust_chain':
        members = [
            rust_build.ChainMember(code=_code(pipeline.get_block(uuid)),
                                   block_type=pipeline.get_block(uuid).type, block_uuid=uuid)
            for uuid in unit.block_uuids
        ]
        built = rust_build.build_chain(rust_build.prepare_chain(
            members, pipeline.repo_path, _unit_environment(pipeline, unit),
        ))
        unit.state = 'cached' if built.cached else 'compiled'
    elif unit.kind == 'rust_block':
        block = pipeline.get_block(unit.block_uuids[0])
        prepared = rust_build.prepare(_code(block), block.type, block.uuid, pipeline.repo_path,
                                      environment=_unit_environment(pipeline, unit))
        built = rust_build.build(prepared, stream=False)
        unit.state = 'cached' if built.cached else 'compiled'
    elif unit.kind == 'r_environment':
        from mage_ai.data_preparation.models.block.r import runtime

        runtime.prepare(runtime.r_config(pipeline.repo_path, _unit_environment(pipeline, unit)))
        unit.state = 'compiled'


def status(pipeline) -> Dict:
    """
    What the editor shows: the running compilation; else the last one while the code still
    matches it, with each unit's result and error; else what compiling would build now.
    """
    current = latest(pipeline)
    # The job before its record: a job saves its record, then ends, so one seen ended here
    # is in the record read below. Read after the record, a job that ended in between was
    # shown completed with no last_compiled.
    seen = current.to_dict() if current is not None else None
    record = _read_record(pipeline)
    last = last_compiled(pipeline, record)
    # The summary describes the pipeline as it is now, whichever compilation is shown.
    summary = summary_for(pipeline)
    if seen is not None and seen['state'] == 'running':
        return dict(seen, last_compiled=last, summary=summary)
    code = fingerprint(pipeline)
    if seen is not None and current.fingerprint == code:
        return dict(seen, last_compiled=last, summary=summary)
    if record is not None and record.get('fingerprint') == code:
        shown = {k: v for k, v in record.items() if k != 'fingerprint'}
        return dict(shown, last_compiled=last, summary=summary)
    units = units_for(pipeline)
    return dict(
        Compilation(
            pipeline_uuid=pipeline.uuid,
            repo_path=pipeline.repo_path,
            units=units,
            summary=summary,
            state='none' if units else 'nothing',
            started_at=None,
        ).to_dict(),
        last_compiled=last,
    )


def _run(compilation: Compilation, pipeline) -> None:
    code = (compilation.fingerprint or ':').split(':')[0]
    for unit in compilation.units:
        unit.state = 'compiling'
        started = time.monotonic()
        try:
            _compile_unit(pipeline, unit)
        except Exception as error:
            unit.state = 'failed'
            unit.error = str(error) or traceback.format_exc()[-2000:]
        unit.seconds = round(time.monotonic() - started, 2)
    # A block that reads a column its upstream block's contract does not list fails the
    # compilation; one inferred from a stored output only warns (columns.py).
    try:
        from mage_ai.orchestration import columns

        found = columns.check(pipeline)
    except Exception:
        found = []
    if found:
        declared = [f for f in found if f.severity == 'error']
        compilation.units.append(Unit(
            kind='column_check',
            label='Columns between blocks',
            language='python',
            block_uuids=sorted({f.block for f in found}),
            state='failed' if declared else 'checked',
            error='\n'.join(f.to_dict()['message'] for f in declared) or None,
            warnings=[f.to_dict()['message'] for f in found if f.severity != 'error'],
        ))
    compilation.finished_at = time.time()
    # The code as it started, the Rust workspace as the builds left it: a build adds its
    # crate to Cargo.lock, which is no change to what was compiled.
    compilation.fingerprint = f'{code}:{environment_fingerprint(pipeline)}'
    state = 'failed' if any(u.state == 'failed' for u in compilation.units) else 'completed'
    # The record first, so whoever sees the compilation finish also sees it recorded.
    try:
        _save_record(compilation, pipeline, state)
    except Exception as error:
        logging.getLogger(__name__).warning(
            'Pipeline %s compiled, but its compilation could not be recorded: %s',
            compilation.pipeline_uuid, error,
        )
    compilation.state = state
    if compilation.rerun:
        # The code changed while it compiled: compile what was saved since.
        request(compilation.pipeline_uuid, compilation.repo_path)


def start(pipeline, automatic: bool = False, wait: bool = False) -> Compilation:
    """Compiles the pipeline in the background; returns its compilation, the running one
    when one is running."""
    key = f'{pipeline.repo_path}:{pipeline.uuid}'
    code = fingerprint(pipeline)
    with _lock:
        current = _compilations.get(key)
        if current is not None and current.state == 'running':
            if (current.fingerprint or ':').split(':')[0] != code.split(':')[0]:
                current.rerun = True
            return current
        units = units_for(pipeline)
        compilation = Compilation(
            pipeline_uuid=pipeline.uuid,
            repo_path=pipeline.repo_path,
            units=units,
            summary=summary_for(pipeline),
            automatic=automatic,
            fingerprint=code,
        )
        if not units:
            compilation.state = 'nothing'
            compilation.finished_at = time.time()
        _compilations[key] = compilation
    if units:
        thread = threading.Thread(target=_run, args=(compilation, pipeline), daemon=True)
        thread.start()
        if wait:
            thread.join()
    return compilation


def latest(pipeline) -> Optional[Compilation]:
    return _compilations.get(f'{pipeline.repo_path}:{pipeline.uuid}')


def request(pipeline_uuid: str, repo_path: str) -> None:
    """After a save: compiles the pipeline once saves stop for DEBOUNCE_SECONDS, when it
    has anything to compile."""
    key = f'{repo_path}:{pipeline_uuid}'

    def compile_now():
        from mage_ai.data_preparation.models.pipeline import Pipeline

        with _lock:
            _timers.pop(key, None)
        try:
            pipeline = Pipeline.get(pipeline_uuid, repo_path=repo_path)
            if units_for(pipeline):
                start(pipeline, automatic=True)
        except Exception:
            # Compiling ahead is a convenience: a run still compiles what it needs.
            pass

    with _lock:
        timer = _timers.pop(key, None)
        if timer is not None:
            timer.cancel()
        timer = threading.Timer(DEBOUNCE_SECONDS, compile_now)
        timer.daemon = True
        _timers[key] = timer
        timer.start()


def request_for(pipeline) -> None:
    """After the pipeline or one of its blocks is saved: compile it ahead when it has
    Python, R or Rust blocks."""
    if pipeline is None or not getattr(pipeline, 'uuid', None):
        return
    if compiled_blocks(pipeline):
        request(pipeline.uuid, pipeline.repo_path)


def compile_active_pipelines(repo_path: str) -> Optional[threading.Thread]:
    """
    At server start: compiles, one at a time in the background, the pipelines with an
    active trigger whose last compilation is missing or no longer matches their code, so
    scheduled runs do not build on their first run. MAGE_COMPILE_ON_START=off turns it off.
    """
    import os

    if os.getenv('MAGE_COMPILE_ON_START', 'on').lower() in ('off', '0', 'false'):
        return None

    def compile_all():
        from mage_ai.data_preparation.models.pipeline import Pipeline
        from mage_ai.data_preparation.models.triggers import ScheduleStatus
        from mage_ai.orchestration.db import db_connection
        from mage_ai.orchestration.db.models.schedules import PipelineSchedule

        try:
            db_connection.start_session()
            uuids = sorted({
                schedule.pipeline_uuid for schedule in PipelineSchedule.query.filter(
                    PipelineSchedule.status == ScheduleStatus.ACTIVE,
                ).all()
                if not schedule.repo_path or schedule.repo_path == repo_path
            })
        except Exception as error:
            logging.getLogger(__name__).warning(
                'Could not list the active pipelines to compile: %s', error,
            )
            return
        for uuid in uuids:
            try:
                pipeline = Pipeline.get(uuid, repo_path=repo_path, check_if_exists=True)
                if pipeline is None or not compiled_blocks(pipeline):
                    continue
                last = last_compiled(pipeline)
                if last and last['up_to_date']:
                    continue
                start(pipeline, automatic=True, wait=True)
            except Exception as error:
                logging.getLogger(__name__).warning(
                    'Could not compile pipeline %s: %s', uuid, error,
                )

    thread = threading.Thread(target=compile_all, daemon=True, name='mage-compile-on-start')
    thread.start()
    return thread

"""
A block run whose code ran again after an earlier attempt had finished it.

L-278 ran every block twice when the metadata database went away mid-run, and nothing showed
it: every run ended COMPLETED. A block's code finishing is the point after which running it
again can repeat its side effects (rows written twice, messages sent twice). The worker marks
that point per attempt in a small file beside the block's outputs, written without the
database, which may be the thing that failed. When a later attempt of the same block run
starts and finds an earlier attempt marked, the block run's log and its metrics say so
(ran_again_after_attempt), and mage runs show names it. A retry asked for by a person clears
the marks: running again is what was wanted.

One file per block run attempt that finishes, a few bytes; an attempt start reads it once.
"""
import json
import logging
import os
from typing import Iterable, Optional, Set, Tuple

logger = logging.getLogger(__name__)

FOLDER = '.block_run_effects'
METRIC = 'ran_again_after_attempt'

_marked: Set[Tuple[int, int]] = set()


def _path(block_run_id: int) -> Optional[str]:
    from mage_ai.orchestration.db import patience

    try:
        notes = patience.notes_folder()
    except Exception:
        return None
    return os.path.join(os.path.dirname(notes), FOLDER, f'{int(block_run_id)}.json')


def _read(path: str) -> list:
    try:
        with open(path, encoding='utf-8') as file:
            finished = json.load(file).get('finished') or []
    except (OSError, ValueError, AttributeError):
        return []
    return [value for value in finished if isinstance(value, int)]


def mark_finished(block_run_id: int, attempt: int) -> None:
    """The block's code finished in this attempt; once per attempt and process."""
    key = (block_run_id, attempt)
    if attempt is None or key in _marked:
        return
    _marked.add(key)
    path = _path(block_run_id)
    if path is None:
        return
    try:
        finished = sorted(set(_read(path)) | {attempt})
        os.makedirs(os.path.dirname(path), exist_ok=True)
        temporary = f'{path}.{os.getpid()}'
        with open(temporary, 'w', encoding='utf-8') as file:
            json.dump(dict(finished=finished), file)
        os.replace(temporary, path)
    except OSError as error:
        logger.debug('The effects mark of BlockRun %s was not written: %s', block_run_id, error)


def finished_before(block_run_id: int, attempt: int) -> Optional[int]:
    """The latest earlier attempt of this block run whose code finished, if any."""
    if attempt is None:
        return None
    path = _path(block_run_id)
    if path is None or not os.path.exists(path):
        return None
    earlier = [value for value in _read(path) if value < attempt]
    return max(earlier) if earlier else None


def note_a_repeat(block_run_id: int, attempt: int) -> Optional[int]:
    """
    At an attempt's start: when an earlier attempt had finished the block's code, says so in
    the log and in the block run's metrics. Returns that earlier attempt.
    """
    earlier = finished_before(block_run_id, attempt)
    if earlier is None:
        return None
    logger.warning(
        'BlockRun %s runs again (attempt %s) after attempt %s had finished its code: what the '
        'block writes or sends outside MageML may be repeated. Its result was not recorded, '
        'as when a worker stops or the metadata database is away; make the block\'s writes '
        'idempotent (replace a partition, upsert by key) if it must survive that.',
        block_run_id, attempt, earlier,
    )
    try:
        from mage_ai.orchestration.db import db_connection
        from mage_ai.orchestration.db.models.schedules import BlockRun

        block_run = db_connection.session.get(BlockRun, block_run_id)
        if block_run is not None:
            block_run.metrics = dict(block_run.metrics or {}, **{METRIC: earlier})
            db_connection.session.commit()
    except Exception as error:
        logger.warning('BlockRun %s: the repeat was not recorded: %s', block_run_id, error)
    return earlier


def clear(block_run_ids: Iterable[int]) -> None:
    """A retry a person asked for: running again is what was wanted."""
    for block_run_id in block_run_ids or []:
        path = _path(block_run_id)
        if path is None:
            continue
        try:
            os.remove(path)
        except OSError:
            pass

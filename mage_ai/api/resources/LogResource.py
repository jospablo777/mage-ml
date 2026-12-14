import os
from datetime import datetime
from typing import Dict, List

from sqlalchemy import or_
from sqlalchemy.orm import aliased

from mage_ai.api.operations.constants import META_KEY_LIMIT
from mage_ai.api.resources.GenericResource import GenericResource
from mage_ai.api.utils import get_query_timestamps
from mage_ai.data_preparation.logging import log_windows
from mage_ai.data_preparation.logging.logger_manager_factory import LoggerManagerFactory
from mage_ai.data_preparation.models.block.constants import LOG_PARTITION_EDIT_PIPELINE
from mage_ai.data_preparation.models.file import File
from mage_ai.data_preparation.models.pipeline import Pipeline
from mage_ai.orchestration.db import safe_db_query
from mage_ai.orchestration.db.models.schedules import (
    BlockRun,
    PipelineRun,
    PipelineSchedule,
)
from mage_ai.server.logger import Logger

MAX_LOG_FILES = 20
# A text search reads more files, and returns only those with a matching line.
MAX_SEARCH_LOG_FILES = 200


def matching_lines(logs_item: Dict, text: str) -> Dict:
    """
    The log file with only the lines that contain text, ignoring case, or None. A local log
    is searched over all its segments, not only the lines its item carries.
    """
    path = logs_item.get('path')
    if path and 'first_line' in logs_item and os.path.isfile(path):
        return log_windows.search(path, text)
    needle = text.lower()
    lines = [
        line for line in (logs_item.get('content') or '').splitlines()
        if needle in line.lower()
    ]
    if not lines:
        return None
    return dict(logs_item, content='\n'.join(lines))
server_logger = Logger().new_server_logger(__name__)


def _redacted_for(logs, pipeline_uuid: str, user):
    """Logs of a pipeline with column tags this user may not read: what looks personal in
    their lines (emails, phones, card numbers, national ids) is redacted (column_tags.py)."""
    from mage_ai.data_preparation import column_tags
    from mage_ai.settings.repo import get_repo_path

    if not pipeline_uuid or not logs:
        return logs
    try:
        hidden = column_tags.hidden_tags_in_pipeline(get_repo_path(user=user), pipeline_uuid,
                                                     user)
    except Exception:
        # Settings that cannot be read: redact rather than show.
        hidden = {'unknown'}
    if not hidden:
        return logs

    def walk(value):
        if isinstance(value, list):
            return [walk(v) for v in value]
        if isinstance(value, dict):
            return {k: column_tags.redact_text(v) if k == 'content' and isinstance(v, str)
                    else walk(v) for k, v in value.items()}
        return value

    return walk(logs)


class LogResource(GenericResource):
    @classmethod
    @safe_db_query
    async def collection(self, query, meta, user, **kwargs):
        parent_model = kwargs['parent_model']

        arr = []
        if type(parent_model) is BlockRun:
            # In the shape of a pipeline's logs: the block run's log was one mapping, which
            # the result set read as a list of its keys (I-913).
            arr = [dict(block_run_logs=[parent_model.logs], pipeline_run_logs=[],
                        total_block_run_log_count=1, total_pipeline_run_log_count=0)]
            pipeline_uuid = parent_model.pipeline_run.pipeline_uuid
        elif issubclass(parent_model.__class__, Pipeline):
            arr = await self.__pipeline_logs(parent_model, query, meta)
            pipeline_uuid = parent_model.uuid
        else:
            pipeline_uuid = None
        arr = _redacted_for(arr, pipeline_uuid, user)

        return self.build_result_set(
            arr,
            user,
            **kwargs,
        )

    @classmethod
    @safe_db_query
    async def __pipeline_logs(self, pipeline: Pipeline, query_arg, meta) -> List[Dict]:
        pipeline_uuid = pipeline.uuid
        # The lines of one log before a line the page shows (log_windows.py).
        log_path = ((query_arg.get('log_path') or [None])[0] or '').strip()
        if log_path:
            return [self.__earlier_lines(pipeline, log_path, query_arg)]
        # Text search over the logs (upstream #6105).
        text = ((query_arg.get('text') or [None])[0] or '').strip()
        max_files = MAX_SEARCH_LOG_FILES if text else MAX_LOG_FILES

        def keep(logs_item: Dict):
            return matching_lines(logs_item, text) if text else logs_item

        start_timestamp, end_timestamp = get_query_timestamps(query_arg)
        pipeline_schedule_ids = query_arg.get('pipeline_schedule_id[]', [None])
        if pipeline_schedule_ids:
            pipeline_schedule_ids = pipeline_schedule_ids[0]
        if pipeline_schedule_ids:
            pipeline_schedule_ids = pipeline_schedule_ids.split(',')
        else:
            pipeline_schedule_ids = []

        block_uuids = query_arg.get('block_uuid[]', [None])
        if block_uuids:
            block_uuids = block_uuids[0]
        if block_uuids:
            block_uuids = block_uuids.split(',')
        else:
            block_uuids = []

        pipeline_run_ids = query_arg.get('pipeline_run_id[]', [None])
        if pipeline_run_ids:
            pipeline_run_ids = pipeline_run_ids[0]
        if pipeline_run_ids:
            pipeline_run_ids = pipeline_run_ids.split(',')
        else:
            pipeline_run_ids = []

        block_run_ids = query_arg.get('block_run_id[]', [None])
        if block_run_ids:
            block_run_ids = block_run_ids[0]
        if block_run_ids:
            block_run_ids = block_run_ids.split(',')
        else:
            block_run_ids = []

        a = aliased(PipelineRun, name='a')
        b = aliased(PipelineSchedule, name='b')
        c = aliased(BlockRun, name='c')

        columns = [
            a.execution_date,
            a.pipeline_schedule_id,
            a.pipeline_schedule_id,
            a.pipeline_uuid,
            a.variables,
        ]

        total_pipeline_run_log_count = 0
        pipeline_run_logs = []

        @safe_db_query
        def get_pipeline_runs():
            query = (
                PipelineRun.
                select(*columns).
                join(b, a.pipeline_schedule_id == b.id).
                filter(b.pipeline_uuid == pipeline_uuid).
                # Ties by id: the page shows the first MAX_LOG_FILES logs.
                order_by(a.created_at.desc(), a.id.desc())
            )

            if len(pipeline_schedule_ids):
                query = (
                    query.
                    filter(a.pipeline_schedule_id.in_(pipeline_schedule_ids))
                )

            if len(pipeline_run_ids):
                query = (
                    query.
                    filter(a.id.in_(pipeline_run_ids))
                )

            if start_timestamp:
                query = (
                    query.
                    filter(a.execution_date >= start_timestamp)
                )

            if end_timestamp:
                query = (
                    query.
                    filter(a.execution_date <= end_timestamp)
                )
            total_pipeline_run_log_count = query.count()
            if meta.get(META_KEY_LIMIT, None) is not None:
                rows = query.limit(meta[META_KEY_LIMIT])
            else:
                rows = query.all()
            return dict(
                total_pipeline_run_log_count=total_pipeline_run_log_count,
                rows=rows,
            )

        if not len(block_uuids) and not len(block_run_ids):
            pipeline_run_results = get_pipeline_runs()
            total_pipeline_run_log_count = pipeline_run_results['total_pipeline_run_log_count']
            pipeline_run_rows = pipeline_run_results['rows']

            processed_pipeline_run_log_files = set()
            for row in pipeline_run_rows:
                model = PipelineRun()
                model.execution_date = row.execution_date
                model.pipeline_schedule_id = row.pipeline_schedule_id
                model.pipeline_uuid = row.pipeline_uuid
                model.variables = row.variables
                logs = await model.logs_async()
                for logs_item in logs:
                    pipeline_log_file_path = logs_item.get('path')
                    if pipeline_log_file_path not in processed_pipeline_run_log_files:
                        processed_pipeline_run_log_files.add(pipeline_log_file_path)
                        logs_item = keep(logs_item)
                        if logs_item:
                            pipeline_run_logs.append(logs_item)
                if len(pipeline_run_logs) >= max_files:
                    break

        @safe_db_query
        def get_block_runs():
            query = (
                BlockRun.
                select(*(columns + [
                    c.block_uuid,
                ])).
                join(a, a.id == c.pipeline_run_id).
                join(b, a.pipeline_schedule_id == b.id).
                filter(b.pipeline_uuid == pipeline_uuid).
                order_by(c.started_at.desc(), c.id.desc())
            )

            if len(block_uuids):
                ors = []
                for block_uuid in block_uuids:
                    ors.append(c.block_uuid.like(f'{block_uuid}%'))

                query = (
                    query.
                    filter(or_(*ors))
                )

            if len(block_run_ids):
                query = (
                    query.
                    filter(c.id.in_(block_run_ids))
                )

            if len(pipeline_schedule_ids):
                query = (
                    query.
                    filter(a.pipeline_schedule_id.in_(pipeline_schedule_ids))
                )

            if len(pipeline_run_ids):
                query = (
                    query.
                    filter(a.id.in_(pipeline_run_ids))
                )

            if start_timestamp:
                query = (
                    query.
                    filter(a.execution_date >= start_timestamp)
                )

            if end_timestamp:
                query = (
                    query.
                    filter(a.execution_date <= end_timestamp)
                )

            if meta.get(META_KEY_LIMIT, None) is not None:
                rows = query.limit(meta[META_KEY_LIMIT])
            else:
                rows = query.all()

            total_block_run_log_count = query.count()
            return dict(
                total_block_run_log_count=total_block_run_log_count,
                rows=rows,
            )

        block_run_results = get_block_runs()
        total_block_run_log_count = block_run_results['total_block_run_log_count']
        rows = block_run_results['rows']

        block_run_logs = []

        processed_block_run_log_files = set()
        for row in rows:
            model = PipelineRun()
            model.execution_date = row.execution_date
            model.pipeline_schedule_id = row.pipeline_schedule_id
            model.pipeline_uuid = row.pipeline_uuid
            model.variables = row.variables

            model2 = BlockRun()
            model2.block_uuid = row.block_uuid
            model2.pipeline_run = model

            logs = await model2.logs_async(repo_path=pipeline.repo_path if pipeline else None)
            block_log_file_path = logs.get('path')
            if block_log_file_path not in processed_block_run_log_files:
                processed_block_run_log_files.add(block_log_file_path)
                logs = keep(logs)
                if logs:
                    block_run_logs.append(logs)

            if len(block_run_logs) >= max_files:
                break

        for block in pipeline.blocks_by_uuid.values():
            logger = LoggerManagerFactory.get_logger_manager(
                partition=LOG_PARTITION_EDIT_PIPELINE,
                pipeline_uuid=pipeline_uuid,
                subpartition=block.uuid,
            )

            def __filter(file: File) -> bool:
                should_add = True

                try:
                    dsts = datetime.strptime(file.filename.split('.')[0], '%Y%m%dT%H%M%S')

                    if start_timestamp:
                        should_add = should_add and start_timestamp <= dsts
                    if end_timestamp:
                        should_add = should_add and dsts <= end_timestamp
                except ValueError as err:
                    server_logger.warning(f'__filter: {err}')
                    should_add = False

                return should_add

            edit_logs = await logger.get_logs_in_subpartition_async(filter_func=__filter)
            block_run_logs += [item for item in (keep(i) for i in edit_logs) if item]

        return [
            {
                'block_run_logs': block_run_logs,
                'pipeline_run_logs': pipeline_run_logs,
                'total_block_run_log_count': total_block_run_log_count,
                'total_pipeline_run_log_count': total_pipeline_run_log_count,
            },
        ]

    @classmethod
    def __earlier_lines(self, pipeline: Pipeline, log_path: str, query_arg) -> Dict:
        """
        The window of lines of the log at log_path that ends before before_line, for a page
        that shows a later window. The path must be a log of this pipeline.
        """
        from mage_ai.api.errors import ApiError
        from mage_ai.data_preparation.logging.logger_manager import pipeline_logs_dir
        from mage_ai.data_preparation.models.errors import FileNotInProjectError
        from mage_ai.data_preparation.models.file import ensure_path_is_in_directory

        logs_root = pipeline_logs_dir(pipeline.uuid, repo_path=pipeline.repo_path)
        try:
            path = ensure_path_is_in_directory(log_path, logs_root)
        except FileNotInProjectError as error:
            # Refused, as the files API refuses it: it answered 500 (Linux campaign, L-165).
            refused = ApiError.RESOURCE_INVALID.copy()
            refused.update(message=str(error))
            raise ApiError(refused)

        def number(key: str, default=None):
            value = (query_arg.get(key) or [None])[0]
            return int(value) if value not in (None, '') else default

        item = log_windows.window(
            path,
            before_line=number('before_line'),
            lines=number('lines', log_windows.WINDOW_LINES),
        )
        return {
            'block_run_logs': [item],
            'pipeline_run_logs': [],
            'total_block_run_log_count': 1,
            'total_pipeline_run_log_count': 0,
        }

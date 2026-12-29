from __future__ import annotations

import json
import os
import subprocess
import sys
from contextlib import contextmanager, redirect_stdout
from logging import Logger
from typing import Callable, Dict, Generator, List, Optional

from mage_ai.data_integrations.destinations.truncate import (
    should_truncate,
    truncate_destination_table,
)
from mage_ai.data_integrations.logger.utils import print_log_from_line
from mage_ai.data_integrations.private_arguments import private_arguments
from mage_ai.data_integrations.utils.config import (
    build_config,
    get_batch_fetch_limit,
    get_catalog_by_stream,
)
from mage_ai.data_preparation import decorators
from mage_ai.data_preparation.models.block import Block
from mage_ai.data_preparation.models.block.data_integration.constants import (
    CONFIG_KEY_CLEAN_UP_INPUT_FILE,
)
from mage_ai.data_preparation.models.block.integration.records import records_per_call
from mage_ai.data_preparation.models.constants import BlockType
from mage_ai.data_preparation.shared.stream import StreamToLogger
from mage_ai.shared.hash import merge_dict
from mage_ai.shared.loaded import lazy_module
from mage_ai.shared.security import filter_out_config_values

pd = lazy_module('pandas')


class IntegrationBlock(Block):
    @contextmanager
    def _redirect_streams(
        self,
        build_block_output_stdout: Callable[..., object] = None,
        from_notebook: bool = False,
        logger: Logger = None,
        logging_tags: Dict = None,
    ) -> Generator[None, None, None]:
        if build_block_output_stdout:
            stdout = build_block_output_stdout(self.uuid)
        elif logger is not None and not from_notebook:
            stdout = StreamToLogger(logger, logging_tags=logging_tags)
        else:
            stdout = sys.stdout

        try:
            with redirect_stdout(stdout) as out:
                yield out
        finally:
            if isinstance(stdout, StreamToLogger):
                stdout.flush()

    def _execute_block(
        self,
        outputs_from_input_vars,
        execution_partition: str = None,
        from_notebook: bool = False,
        global_vars: Dict = None,
        input_vars: List = None,
        logger: Logger = None,
        logging_tags: Dict = None,
        input_from_output: Dict = None,
        runtime_arguments: Dict = None,
        **kwargs,
    ) -> List:
        if logging_tags is None:
            logging_tags = dict()

        index = self.template_runtime_configuration.get('index', None)
        is_last_block_run = self.template_runtime_configuration.get('is_last_block_run', False)
        selected_streams = self.template_runtime_configuration.get('selected_streams', [])
        stream = selected_streams[0] if len(selected_streams) >= 1 else None
        destination_table = self.template_runtime_configuration.get('destination_table', stream)
        query_data = runtime_arguments or {}
        query_data = query_data.copy()

        tags = dict(block_tags=dict(
            destination_table=destination_table,
            index=index,
            stream=stream,
            type=self.type,
            uuid=self.uuid,
        ))
        updated_logging_tags = merge_dict(
            logging_tags,
            dict(tags=tags),
        )

        variables_dictionary_for_config = merge_dict(global_vars, {
            'pipeline.name': self.pipeline.name if self.pipeline else None,
            'pipeline.uuid': self.pipeline.uuid if self.pipeline else None,
        })

        if index is not None:
            source_state_file_path = self.pipeline.source_state_file_path(
                destination_table=destination_table,
                stream=stream,
            )
            destination_state_file_path = self.pipeline.destination_state_file_path(
                destination_table=destination_table,
                stream=stream,
            )
            source_output_file_path = self.pipeline.source_output_file_path(stream, index)

            stream_catalog = get_catalog_by_stream(
                self.pipeline.data_loader.file_path,
                stream,
                global_vars,
                pipeline=self.pipeline,
            ) or dict()

            replication_method = stream_catalog.get('replication_method')
            # An INCREMENTAL stream's batches of one run all read from the bookmark the
            # previous run ended with, each its own slice (_offset below). Moved after each
            # batch, the bookmark (compared with >=) made the next batch read the last row
            # of the one before again.
            if replication_method == 'LOG_BASED' or (
                replication_method == 'INCREMENTAL' and not index
            ):
                from mage_integrations.sources.utils import (
                    update_source_state_from_destination_state,
                )
                update_source_state_from_destination_state(
                    source_state_file_path,
                    destination_state_file_path,
                )

        outputs = []
        if BlockType.DATA_LOADER == self.type:
            lines_in_file = 0

            with open(source_output_file_path, 'w', encoding='utf-8') as f:
                config, config_json = build_config(
                    self.pipeline.data_loader.file_path,
                    variables_dictionary_for_config,
                )
                batch_fetch_limit = get_batch_fetch_limit(config)

                if stream_catalog.get('replication_method') in ('FULL_TABLE', 'INCREMENTAL') or (
                    stream_catalog.get('replication_method') == 'LOG_BASED' and
                    not stream_catalog.get('bookmark_properties')
                ):
                    query_data['_offset'] = batch_fetch_limit * index
                    # The engine's SQL sources continue after the last row of the batch before,
                    # in the read's order, where the stream has key properties: at an offset, a
                    # row updated between two batches moved the next boundary's row out of
                    # both (the other sources read at the offset).
                    if index:
                        after_line = last_record_line(
                            self.pipeline.source_output_file_path(stream, index - 1),
                        )
                        if after_line:
                            query_data['_after_line'] = after_line
                if not is_last_block_run:
                    query_data['_limit'] = batch_fetch_limit

                from mage_ai.data_integrations import singer_runtime

                # The engine's Rust program when it has the source and the stream (ADR-0050).
                head = singer_runtime.program(
                    'source',
                    self.pipeline.source_uuid,
                    self.pipeline.source_file_path,
                    self.pipeline.source_file_path,
                    config=config,
                )
                args = head + [
                    '--config_json',
                    config_json,
                    '--log_to_stdout',
                    '1',
                    '--settings',
                    self.pipeline.settings_file_path,
                    '--state',
                    source_state_file_path,
                    '--query_json',
                    json.dumps(query_data),
                ]

                if len(selected_streams) >= 1:
                    args += [
                        '--selected_streams_json',
                        json.dumps(selected_streams),
                    ]

                engine = singer_runtime.is_engine(args)
                if engine:
                    # The engine writes the lines into the file itself; only logs come here.
                    args += ['--output_file_path', source_output_file_path]
                with private_arguments(args, 'source') as command:
                    proc = subprocess.Popen(command, stdout=subprocess.PIPE,
                                            stderr=subprocess.STDOUT)

                    for line in proc.stdout:
                        if not engine:
                            f.write(line.decode())
                            lines_in_file += 1
                        print_log_from_line(
                            line,
                            config=config,
                            logger=logger,
                            logging_tags=logging_tags,
                            tags=tags,
                        )
                    proc.wait()

                outputs.append(proc)

            proc.communicate()
            if proc.returncode != 0 and proc.returncode is not None:
                cmd = proc.args if isinstance(proc.args, str) else str(proc.args)
                raise singer_runtime.run_failed(
                    proc.returncode,
                    filter_out_config_values(cmd, config),
                    args,
                    'source',
                    self.pipeline.source_uuid,
                )

            if engine:
                with open(source_output_file_path, 'rb') as written:
                    lines_in_file = sum(chunk.count(b'\n') for chunk in iter(
                        lambda: written.read(1 << 20), b''))
            file_size = os.path.getsize(source_output_file_path)
            msg = f'Finished writing {file_size} bytes with {lines_in_file} lines to output '\
                f'file {source_output_file_path}.'
            if logger:
                logger.info(msg, **updated_logging_tags)
            else:
                print(msg)
        elif BlockType.TRANSFORMER == self.type:
            # One implementation with exported services' Python workers.
            from mage_integrations.transformers.records import transform_file

            decorated_functions = []
            test_functions = []

            results = {
                self.type: self._block_decorator(decorated_functions),
                'test': self._block_decorator(test_functions),
            }
            results.update(outputs_from_input_vars)

            decorators.run(self.content, results)

            per_call = records_per_call(self.configuration)
            input_kwargs = merge_dict(
                global_vars,
                dict(
                    index=index,
                    query=query_data,
                    stream=stream,
                ),
            )

            def __call(frame: pd.DataFrame):
                input_vars = [frame]
                block_function = self._validate_execution(decorated_functions, input_vars)
                if block_function is None:
                    return None
                return self.execute_block_function(
                    block_function,
                    input_vars,
                    global_vars=input_kwargs,
                    from_notebook=from_notebook,
                )

            def __log(message: str):
                if logger:
                    logger.info(message, **updated_logging_tags)
                else:
                    print(message)

            records_read, records_transformed = transform_file(
                source_output_file_path,
                __call,
                per_call,
                stream_catalog['schema']['properties'],
                stream,
                __log,
            )

            msg = f'Transformed {records_read} total records for stream {stream} into ' \
                f'{records_transformed} records, {per_call} records per call.'
            file_size = os.path.getsize(source_output_file_path)
            msg2 = f'Finished writing {file_size} bytes to output file {source_output_file_path}.'
            if logger:
                logger.info(msg, **updated_logging_tags)
                logger.info(msg2, **updated_logging_tags)
            else:
                print(msg)
                print(msg2)

            self.test_functions = test_functions
        elif BlockType.DATA_EXPORTER == self.type:
            override = {}
            if destination_table:
                override['table'] = destination_table

            file_size = os.path.getsize(source_output_file_path)
            msg = f'Reading {file_size} bytes from {source_output_file_path} as input file.'
            if logger:
                logger.info(msg, **updated_logging_tags)
            else:
                print(msg)

            config, config_json = build_config(
                self.pipeline.data_exporter.file_path,
                variables_dictionary_for_config,
                override=override,
            )

            from mage_ai.data_integrations import singer_runtime

            # The engine's Rust program when it has the destination (ADR-0050).
            destination_args = singer_runtime.program(
                'destination',
                self.pipeline.destination_uuid,
                self.pipeline.destination_file_path,
                self.pipeline.destination_file_path,
                config=config,
            ) + [
                '--config_json',
                config_json,
                '--log_to_stdout',
                '1',
                '--settings',
                self.pipeline.data_exporter.file_path,
                '--state',
                self.pipeline.destination_state_file_path(
                    destination_table=destination_table,
                    stream=stream,
                ),
            ]

            # A stream's batches run one after another here, so the first one empties the
            # table for the whole sync.
            if index == 0 and should_truncate(config, stream_catalog.get('replication_method')):
                truncate_destination_table(
                    destination_args,
                    config,
                    logger=logger,
                    logging_tags=logging_tags,
                    tags=tags,
                )

            with private_arguments(
                destination_args + ['--input_file_path', source_output_file_path],
                'destination',
            ) as command:
                proc = subprocess.Popen(
                    command,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.STDOUT,
                )

                for line in proc.stdout:
                    print_log_from_line(
                        line,
                        config=config,
                        logger=logger,
                        logging_tags=logging_tags,
                        tags=tags,
                    )

                proc.communicate()
            if proc.returncode != 0 and proc.returncode is not None:
                cmd = proc.args if isinstance(proc.args, str) else str(proc.args)
                raise singer_runtime.run_failed(
                    proc.returncode,
                    filter_out_config_values(cmd, config),
                    destination_args,
                    'destination',
                    self.pipeline.destination_uuid,
                )

            # Automatically clean up the input file to save space
            if config.get(CONFIG_KEY_CLEAN_UP_INPUT_FILE):
                if os.path.exists(source_output_file_path):
                    os.remove(source_output_file_path)

            outputs.append(proc)

        return outputs


def last_record_line(path: str, chunk: int = 1 << 16) -> Optional[str]:
    """The last RECORD line of a batch's Singer output, read from its end."""
    if not os.path.exists(path):
        return None
    with open(path, 'rb') as file:
        file.seek(0, os.SEEK_END)
        end = file.tell()
        tail = b''
        while end > 0:
            start = max(0, end - chunk)
            file.seek(start)
            tail = file.read(end - start) + tail
            end = start
            lines = tail.split(b'\n')
            # The first piece may be part of a longer line, unless the file's start is read.
            complete = lines if end == 0 else lines[1:]
            for line in reversed(complete):
                if line.startswith(b'{"type": "RECORD"'):
                    return line.decode('utf-8')
            if end > 0:
                tail = lines[0]
    return None


class SourceBlock(IntegrationBlock):
    pass


class DestinationBlock(IntegrationBlock):
    def to_dict(
        self,
        include_content: bool = False,
        include_outputs: bool = False,
        include_block_pipelines: bool = False,
        sample_count: int = None,
        check_if_file_exists: bool = False,
        destination_table: str = None,
        state_stream: str = None,
    ):
        data = {}
        if state_stream and destination_table:
            from mage_ai.data_preparation.models.pipelines.integration_pipeline import (
                IntegrationPipeline,
            )
            integration_pipeline = IntegrationPipeline(
                self.pipeline.uuid, repo_path=self.repo_path
            )
            destination_state_file_path = integration_pipeline.destination_state_file_path(
                destination_table=destination_table,
                stream=state_stream,
            )
            if os.path.isfile(destination_state_file_path):
                with open(destination_state_file_path, 'r', encoding='utf-8') as f:
                    text = f.read()
                    d = json.loads(text) if text else {}
                    bookmark_values = d.get('bookmarks', {}).get(state_stream)
                    data['bookmarks'] = bookmark_values

        return merge_dict(
            super().to_dict(
                include_content=include_content,
                include_outputs=include_outputs,
                include_block_pipelines=include_block_pipelines,
                sample_count=sample_count,
                check_if_file_exists=check_if_file_exists,
            ),
            data,
        )

    async def to_dict_async(
        self,
        include_content: bool = False,
        include_outputs: bool = False,
        include_block_pipelines: bool = False,
        sample_count: int = None,
        check_if_file_exists: bool = False,
        destination_table: str = None,
        state_stream: str = None,
        **kwargs,
    ) -> Dict:
        return self.to_dict(
            include_content=include_content,
            include_outputs=include_outputs,
            include_block_pipelines=include_block_pipelines,
            sample_count=sample_count,
            check_if_file_exists=check_if_file_exists,
            destination_table=destination_table,
            state_stream=state_stream,
        )

    def update(self, data, update_state=False, **kwargs):
        if update_state:
            from mage_ai.data_preparation.models.pipelines.integration_pipeline import (
                IntegrationPipeline,
            )
            from mage_integrations.destinations.utils import (
                update_destination_state_bookmarks,
            )

            integration_pipeline = IntegrationPipeline(
                self.pipeline.uuid, repo_path=self.repo_path
            )
            tap_stream_id = data.get('tap_stream_id')
            destination_table = data.get('destination_table')
            bookmark_values = data.get('bookmark_values', {})
            if tap_stream_id and destination_table:
                destination_state_file_path = integration_pipeline.destination_state_file_path(
                    destination_table=destination_table,
                    stream=tap_stream_id,
                )
                update_destination_state_bookmarks(
                    destination_state_file_path,
                    tap_stream_id,
                    bookmark_values=bookmark_values
                )

        return super().update(data, **kwargs)

    def output_variables(self, execution_partition: str = None) -> List[str]:
        return []


class TransformerBlock(IntegrationBlock):
    pass

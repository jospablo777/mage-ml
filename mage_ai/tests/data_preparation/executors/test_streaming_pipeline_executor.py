import asyncio
import textwrap
import unittest
from pathlib import Path
from unittest.mock import patch

from mage_ai.data_preparation.executors.streaming_pipeline_executor import (
    StreamingPipelineExecutor,
)
from mage_ai.data_preparation.models.block import Block
from mage_ai.data_preparation.models.constants import BlockLanguage, PipelineType
from mage_ai.data_preparation.models.pipeline import Pipeline
from mage_ai.streaming.sources.base import SourceConsumeMethod
from mage_ai.tests.base_test import DBTestCase
from mage_ai.tests.shared.r_utils import requires_r


class FakeSource:
    """Hands over one batch and, as RabbitMQ does, reads its list after the handler."""

    consume_method = SourceConsumeMethod.BATCH_READ

    def __init__(self, later=(), first=None):
        self.messages = first or [dict(id=1), dict(id=2)]
        self.after_handler = None
        # Batches after the first.
        self.later = list(later)

    def batch_read(self, handler):
        handler(self.messages)
        self.after_handler = [dict(m) for m in self.messages]
        for batch in self.later:
            handler(batch)

    def destroy(self):
        pass


class AsyncFakeSource(FakeSource):
    """A custom source that reads with read_async (SourceConsumeMethod.READ_ASYNC)."""

    consume_method = SourceConsumeMethod.READ_ASYNC

    async def read_async(self, handler):
        for message in self.messages:
            await handler(message)


class FakeSink:
    def __init__(self):
        self.batches = []

    def batch_write(self, messages):
        self.batches.append(messages)

    def destroy(self):
        pass


class StreamRunCase(DBTestCase):
    """Builds a streaming pipeline and runs it with a fake source and sinks."""

    def add(self, name, kind, content, upstream=(), language=BlockLanguage.PYTHON,
            configuration=None):
        block = Block.create(
            f'{self.pipeline.uuid}_{name}', kind, self.repo_path, language=language,
            configuration=configuration,
        )
        Path(block.file_path).write_text(textwrap.dedent(content))
        self.pipeline.add_block(block, upstream_block_uuids=[b.uuid for b in upstream])
        return block

    def run_pipeline(self, sink_names, later=(), first=None, variables=None, source=None):
        source = source or FakeSource(later, first)
        sinks = {name: FakeSink() for name in sink_names}
        pipeline = Pipeline.get(self.pipeline.uuid, repo_path=self.repo_path)
        with patch(
            'mage_ai.streaming.sources.source_factory.SourceFactory.get_source',
            return_value=source,
        ), patch(
            'mage_ai.streaming.sinks.sink_factory.SinkFactory.get_sink',
            side_effect=lambda config, **kwargs: sinks[config['name']],
        ), patch.dict('os.environ', {'MAGE_STREAM_RUNTIME': 'python'}):
            # The Python executor's behavior: triggered runs go to the engine otherwise.
            StreamingPipelineExecutor(pipeline).execute(
                retry_config=dict(retries=0), global_vars=variables or {},
            )
        return source, sinks


class StreamingPipelineExecutorTest(StreamRunCase):
    def build(self, mutate, transformer_last):
        """
        A source with a transformer, which changes the messages, and a sink; the block
        added last is the last to get the messages.
        """
        self.pipeline = Pipeline.create(
            f'{self._testMethodName}_{transformer_last}', repo_path=self.repo_path,
            pipeline_type=PipelineType.STREAMING,
        )
        self.addCleanup(self.pipeline.delete)
        source = self.add('source', 'data_loader', 'connector_type: kafka\n',
                          language=BlockLanguage.YAML)

        def sink(name, upstream):
            self.add(name, 'data_exporter', f'connector_type: dummy\nname: {name}\n',
                     upstream=[upstream], language=BlockLanguage.YAML)

        if transformer_last:
            sink('direct', source)
        transformer = self.add('mutate', 'transformer', f'''
            @transformer
            def transform(messages, *args, **kwargs):
                {mutate}
                return messages
        ''', upstream=[source])
        sink('after', transformer)
        if not transformer_last:
            sink('direct', source)
        last = Pipeline.get(self.pipeline.uuid, repo_path=self.repo_path).get_block(
            source.uuid,
        ).downstream_blocks[-1]
        self.assertEqual(last.uuid.endswith('mutate'), transformer_last)

    def test_a_transformer_that_changes_messages_does_not_change_other_branches(self):
        for transformer_last in (False, True):
            with self.subTest(transformer_last=transformer_last):
                self.build("for m in messages:\n                    m['changed'] = True",
                           transformer_last)

                source, sinks = self.run_pipeline(['after', 'direct'])

                self.assertEqual(sinks['after'].batches, [[
                    dict(id=1, changed=True), dict(id=2, changed=True),
                ]])
                self.assertEqual(sinks['direct'].batches, [[dict(id=1), dict(id=2)]])

    def test_the_source_keeps_its_list_when_a_transformer_empties_it(self):
        for transformer_last in (False, True):
            with self.subTest(transformer_last=transformer_last):
                self.build('messages.clear()', transformer_last)

                source, sinks = self.run_pipeline(['after', 'direct'])

                self.assertEqual(source.after_handler, [dict(id=1), dict(id=2)])
                self.assertEqual(sinks['direct'].batches, [[dict(id=1), dict(id=2)]])
                self.assertEqual(sinks['after'].batches, [[]])

    def test_a_chain_with_one_block_after_each_copies_nothing(self):
        self.pipeline = Pipeline.create(
            self._testMethodName, repo_path=self.repo_path, pipeline_type=PipelineType.STREAMING,
        )
        self.addCleanup(self.pipeline.delete)
        upstream = self.add('source', 'data_loader', 'connector_type: kafka\n',
                            language=BlockLanguage.YAML)
        for name in ['first', 'second']:
            upstream = self.add(name, 'transformer', '''
                @transformer
                def transform(messages, *args, **kwargs):
                    return [dict(m, seen=m.get('seen', 0) + 1) for m in messages]
            ''', upstream=[upstream])
        self.add('sink', 'data_exporter', 'connector_type: dummy\nname: sink\n',
                 upstream=[upstream], language=BlockLanguage.YAML)

        with patch(
            'mage_ai.data_preparation.executors.streaming_pipeline_executor.copy_messages',
        ) as copy_messages:
            _, sinks = self.run_pipeline(['sink'])

        copy_messages.assert_not_called()
        self.assertEqual(sinks['sink'].batches, [[dict(id=1, seen=2), dict(id=2, seen=2)]])

    def test_the_dead_letter_sink_is_not_written_in_the_editor(self):
        """It takes only failing messages, in an exported service."""
        self.pipeline = Pipeline.create(
            self._testMethodName, repo_path=self.repo_path, pipeline_type=PipelineType.STREAMING,
        )
        self.addCleanup(self.pipeline.delete)
        source = self.add('source', 'data_loader', 'connector_type: kafka\n',
                          language=BlockLanguage.YAML)
        self.add('sink', 'data_exporter', 'connector_type: dummy\nname: sink\n',
                 upstream=[source], language=BlockLanguage.YAML)
        self.add('dead', 'data_exporter',
                 'connector_type: dummy\nname: dead\ndead_letter: true\n',
                 upstream=[source], language=BlockLanguage.YAML)

        source, sinks = self.run_pipeline(['sink', 'dead'])

        self.assertEqual(sinks['sink'].batches, [[dict(id=1), dict(id=2)]])
        self.assertEqual(sinks['dead'].batches, [])

    def test_rust_transformers_run_in_their_programs(self):
        """Execute pipeline built them as batch blocks, which a stream block cannot be."""
        self.pipeline = Pipeline.create(
            self._testMethodName, repo_path=self.repo_path, pipeline_type=PipelineType.STREAMING,
        )
        self.addCleanup(self.pipeline.delete)
        source = self.add('source', 'data_loader', 'connector_type: kafka\n',
                          language=BlockLanguage.YAML)
        rust = self.add('rust', 'transformer', '''
            use mage::prelude::*;

            fn transform(messages: Vec<Value>) -> Vec<Value> {
                println!("rust saw {}", messages.len());
                messages.into_iter().map(|mut m| { m["rust"] = json!(true); m }).collect()
            }
        ''', upstream=[source], language=BlockLanguage.RUST)
        self.add('sink', 'data_exporter', 'connector_type: dummy\nname: sink\n',
                 upstream=[rust], language=BlockLanguage.YAML)

        _, sinks = self.run_pipeline(['sink'])

        self.assertEqual(sinks['sink'].batches,
                         [[dict(id=1, rust=True), dict(id=2, rust=True)]])

    @requires_r('arrow', 'jsonlite')
    def test_r_transformers_run_in_their_programs(self):
        self.pipeline = Pipeline.create(
            self._testMethodName, repo_path=self.repo_path, pipeline_type=PipelineType.STREAMING,
        )
        self.addCleanup(self.pipeline.delete)
        source = self.add('source', 'data_loader', 'connector_type: kafka\n',
                          language=BlockLanguage.YAML)
        r = self.add('r', 'transformer', '''
            #* @transformer
            transform <- function(messages, ...) {
              messages$r <- TRUE
              messages
            }
        ''', upstream=[source], language=BlockLanguage.R)
        self.add('sink', 'data_exporter', 'connector_type: dummy\nname: sink\n',
                 upstream=[r], language=BlockLanguage.YAML)

        _, sinks = self.run_pipeline(['sink'])

        self.assertEqual(sinks['sink'].batches, [[dict(id=1, r=True), dict(id=2, r=True)]])


class BroadcastRunTest(StreamRunCase):
    """
    In the editor, Python blocks get the variable `broadcast` as their broadcast values
    (a service's come from its API), read-only, and none without it.
    """

    def tagged(self, variables=None):
        self.pipeline = Pipeline.create(
            self._testMethodName, repo_path=self.repo_path, pipeline_type=PipelineType.STREAMING,
        )
        self.addCleanup(self.pipeline.delete)
        source = self.add('source', 'data_loader', 'connector_type: kafka\n',
                          language=BlockLanguage.YAML)
        tag = self.add('tag', 'transformer', '''
            @transformer
            def tag(messages, *args, **kwargs):
                broadcast = kwargs['broadcast']
                try:
                    broadcast['threshold'] = 0
                except TypeError:
                    pass
                threshold = broadcast.get('threshold', 10)
                return [dict(m, high=m['amount'] > threshold) for m in messages]
        ''', upstream=[source])
        self.add('sink', 'data_exporter', 'connector_type: dummy\nname: sink\n',
                 upstream=[tag], language=BlockLanguage.YAML)
        _, sinks = self.run_pipeline(
            ['sink'], first=[dict(amount=50)], later=[[dict(amount=150)]], variables=variables,
        )
        return [m['high'] for batch in sinks['sink'].batches for m in batch]

    def test_without_values_a_block_uses_its_default(self):
        self.assertEqual(self.tagged(), [True, True])

    def test_a_run_sets_values_with_the_variable(self):
        self.assertEqual(self.tagged(dict(broadcast=dict(threshold=100))), [False, True])


class SqlRunTest(StreamRunCase):
    """In the editor, a stream's SQL block runs on each batch as the engine runs it."""

    def test_a_sql_block_filters_each_batch_with_the_broadcast_values(self):
        self.pipeline = Pipeline.create(
            self._testMethodName, repo_path=self.repo_path, pipeline_type=PipelineType.STREAMING,
        )
        self.addCleanup(self.pipeline.delete)
        source = self.add('source', 'data_loader', 'connector_type: kafka\n',
                          language=BlockLanguage.YAML)
        pick = self.add('pick', 'transformer', '''
            SELECT card, amount > threshold AS high
            FROM {{ df_1 }} CROSS JOIN broadcast
            WHERE card <> 'skip'
        ''', upstream=[source], language=BlockLanguage.SQL)
        self.add('sink', 'data_exporter', 'connector_type: dummy\nname: sink\n',
                 upstream=[pick], language=BlockLanguage.YAML)
        _, sinks = self.run_pipeline(
            ['sink'],
            first=[dict(card='a', amount=50), dict(card='skip', amount=1)],
            later=[[dict(card='b', amount=150)]],
            variables=dict(broadcast=dict(threshold=100)),
        )
        self.assertEqual(
            [m for batch in sinks['sink'].batches for m in batch],
            [dict(card='a', high=False), dict(card='b', high=True)],
        )


    def test_a_temporal_join_reads_its_history_with_one_reader_per_block(self):
        made = []

        class Histories:
            def __init__(self, repo_path, configuration, wait_seconds=0, log=None):
                self.closed = False
                made.append((self, repo_path, wait_seconds))

            def columns(self, history):
                return [('id', 'integer'), ('price', 'numeric')]

            def rows(self, join, messages):
                return [dict(id=7, price=4) if m.get('product_id') == 7 else None
                        for m in messages]

            def close(self):
                self.closed = True

        self.pipeline = Pipeline.create(
            self._testMethodName, repo_path=self.repo_path, pipeline_type=PipelineType.STREAMING,
        )
        self.addCleanup(self.pipeline.delete)
        source = self.add('source', 'data_loader', 'connector_type: kafka\n',
                          language=BlockLanguage.YAML)
        enrich = self.add('enrich', 'transformer', '''
            SELECT o.order_id, p.price FROM {{ df_1 }} AS o
            LEFT JOIN products_history FOR SYSTEM_TIME AS OF o.ordered_at AS p
              ON o.product_id = p.id
        ''', upstream=[source], language=BlockLanguage.SQL)
        self.add('sink', 'data_exporter', 'connector_type: dummy\nname: sink\n',
                 upstream=[enrich], language=BlockLanguage.YAML)
        with patch('mage_ai.streaming.sql.Histories', Histories):
            _, sinks = self.run_pipeline(
                ['sink'],
                first=[dict(order_id=1, product_id=7, ordered_at='2026-11-02T00:00:00Z')],
                later=[[dict(order_id=2, product_id=8, ordered_at='2026-11-02T00:00:00Z')]],
            )
        self.assertEqual(
            [m for batch in sinks['sink'].batches for m in batch],
            [dict(order_id=1, price=4.0), dict(order_id=2, price=None)],
        )
        # The engine's wait for the history, and the connection closed with the stream.
        self.assertEqual([(repo, wait) for _, repo, wait in made], [(self.repo_path, 30)])
        self.assertTrue(made[0][0].closed)


class KeyedStateRunTest(StreamRunCase):
    """In the editor, keyed state lives in memory for the run, from empty."""

    BLOCKS = {
        BlockLanguage.PYTHON: '''
            @transformer
            def count(messages, *args, **kwargs):
                state = kwargs['state']
                for m in messages:
                    state[m['card']] = state.get(m['card'], 0) + 1
                    m['seen'] = state[m['card']]
                return messages
        ''',
        BlockLanguage.RUST: '''
            use mage::prelude::*;

            fn transform(messages: Vec<Value>, state: State) -> Result<Vec<Value>> {
                messages
                    .into_iter()
                    .map(|mut m| {
                        let key = state.key_of(&m);
                        let seen = state.get::<u64>(&key)?.unwrap_or(0) + 1;
                        state.set(&key, seen)?;
                        m["seen"] = json!(seen);
                        Ok(m)
                    })
                    .collect()
            }
        ''',
        BlockLanguage.R: '''
            #* @transformer
            count <- function(messages, ...) {
              messages$seen <- vapply(messages$card, function(card) {
                seen <- state_get(card, default = 0) + 1
                state_set(card, seen)
                seen
              }, numeric(1))
              messages
            }
        ''',
    }

    def counts(self, language):
        self.pipeline = Pipeline.create(
            f'{self._testMethodName}_{language}', repo_path=self.repo_path,
            pipeline_type=PipelineType.STREAMING,
        )
        self.addCleanup(self.pipeline.delete)
        source = self.add('source', 'data_loader', 'connector_type: kafka\n',
                          language=BlockLanguage.YAML)
        count = self.add('count', 'transformer', self.BLOCKS[language], upstream=[source],
                         language=language, configuration=dict(state_key='card'))
        self.add('sink', 'data_exporter', 'connector_type: dummy\nname: sink\n',
                 upstream=[count], language=BlockLanguage.YAML)

        _, sinks = self.run_pipeline(
            ['sink'],
            first=[dict(id=1, card='a'), dict(id=2, card='a')],
            later=[[dict(id=3, card='a')], [dict(id=4, card='b')]],
        )
        return [(m['card'], m['seen']) for batch in sinks['sink'].batches for m in batch]

    EXPECTED = [('a', 1), ('a', 2), ('a', 3), ('b', 1)]

    def test_python_blocks_count_across_batches(self):
        self.assertEqual(self.counts(BlockLanguage.PYTHON), self.EXPECTED)

    def test_rust_blocks_count_across_batches(self):
        self.assertEqual(self.counts(BlockLanguage.RUST), self.EXPECTED)

    @requires_r('arrow', 'jsonlite')
    def test_r_blocks_count_across_batches(self):
        self.assertEqual(self.counts(BlockLanguage.R), self.EXPECTED)

    def test_a_timer_set_in_the_past_fires_with_the_next_batch(self):
        self.pipeline = Pipeline.create(
            self._testMethodName, repo_path=self.repo_path, pipeline_type=PipelineType.STREAMING,
        )
        self.addCleanup(self.pipeline.delete)
        source = self.add('source', 'data_loader', 'connector_type: kafka\n',
                          language=BlockLanguage.YAML)
        watch = self.add('watch', 'transformer', '''
            @transformer
            def watch(messages, *args, **kwargs):
                timers = kwargs['timers']
                out = [dict(fired=key) for key in kwargs['fired']]
                for m in messages:
                    # Due at once: the next batch fires it.
                    timers[m['card']] = kwargs['watermark'] - 1
                    out.append(m)
                return out
        ''', upstream=[source], configuration=dict(state_key='card'))
        self.add('sink', 'data_exporter', 'connector_type: dummy\nname: sink\n',
                 upstream=[watch], language=BlockLanguage.YAML)

        _, sinks = self.run_pipeline(
            ['sink'], first=[dict(card='a')], later=[[dict(card='b')], [dict(card='c')]],
        )

        self.assertEqual(sinks['sink'].batches, [
            [dict(card='a')],
            [dict(fired='a'), dict(card='b')],
            [dict(fired='b'), dict(card='c')],
        ])


class KafkaPipelineCase(DBTestCase):
    """A Kafka source and a dummy sink."""

    def setUp(self):
        super().setUp()
        self.pipeline = Pipeline.create(
            self._testMethodName, repo_path=self.repo_path, pipeline_type=PipelineType.STREAMING,
        )
        self.addCleanup(self.pipeline.delete)
        source = Block.create(f'{self.pipeline.uuid}_source', 'data_loader', self.repo_path,
                              language=BlockLanguage.YAML)
        Path(source.file_path).write_text(
            'connector_type: kafka\nbootstrap_server: localhost:9092\ntopic: orders\n'
            'consumer_group: scoring\n')
        self.pipeline.add_block(source)
        sink = Block.create(f'{self.pipeline.uuid}_sink', 'data_exporter', self.repo_path,
                            language=BlockLanguage.YAML)
        Path(sink.file_path).write_text('connector_type: dummy\nname: sink\n')
        self.pipeline.add_block(sink, upstream_block_uuids=[source.uuid])


class DevelopmentRunTest(KafkaPipelineCase):
    """A stream run from the editor never moves production's consumer group (SAFETY.md 3)."""

    def run_with(self, run):
        seen = {}

        def get_source(config, **kwargs):
            seen.update(config=config, **kwargs)
            return FakeSource()

        with patch('mage_ai.streaming.sources.source_factory.SourceFactory.get_source',
                   side_effect=get_source), \
                patch('mage_ai.streaming.sinks.sink_factory.SinkFactory.get_sink',
                      return_value=FakeSink()):
            run(Pipeline.get(self.pipeline.uuid, repo_path=self.repo_path))
        return seen

    def test_the_editor_reads_with_a_development_group_and_checkpoints(self):
        printed = []

        # As the notebook's StreamBlockOutputToQueue: write, and nothing else.
        class Output:
            def write(self, text):
                printed.append(text)

        with patch.dict('os.environ', {'MAGE_STREAM_RUNTIME': 'python'}):
            seen = self.run_with(lambda p: p.execute_sync(
                build_block_output_stdout=lambda block_uuid, **kwargs: Output(),
                retry_config=dict(), development_user='Ada Lovelace',
            ))

        self.assertEqual(seen['config']['consumer_group'], 'scoring-dev-ada-lovelace')
        self.assertTrue(seen['checkpoint_path'].endswith('streaming_checkpoint_dev'))
        self.assertIn('the group scoring keeps its position', ''.join(printed))

    def test_a_trigger_run_keeps_the_production_group(self):
        with patch.dict('os.environ', {'MAGE_STREAM_RUNTIME': 'python'}):
            seen = self.run_with(
                lambda p: StreamingPipelineExecutor(p).execute(retry_config=dict(retries=0)))

        self.assertEqual(seen['config']['consumer_group'], 'scoring')
        self.assertTrue(seen['checkpoint_path'].endswith('streaming_checkpoint'))

    def test_the_sinks_a_run_writes_are_named_for_confirmation(self):
        from mage_ai.streaming.development import sinks_written

        source = self.pipeline.get_block(f'{self.pipeline.uuid}_source')
        for name, language, content in (
            ('scored', BlockLanguage.YAML, 'connector_type: kafka\ntopic: scored\n'),
            ('failures', BlockLanguage.YAML,
             'connector_type: kafka\ntopic: failed\ndead_letter: true\n'),
            ('custom', BlockLanguage.PYTHON, '@streaming_sink\nclass Sink:\n    pass\n'),
        ):
            block = Block.create(f'{self.pipeline.uuid}_{name}', 'data_exporter',
                                 self.repo_path, language=language)
            Path(block.file_path).write_text(content)
            self.pipeline.add_block(block, upstream_block_uuids=[source.uuid])

        found = sinks_written(Pipeline.get(self.pipeline.uuid, repo_path=self.repo_path))

        self.assertEqual(sorted(found), sorted([
            (f'{self.pipeline.uuid}_scored', 'kafka scored'),
            (f'{self.pipeline.uuid}_custom', 'a Python sink'),
        ]))


class TriggerRuntimeTest(KafkaPipelineCase):
    """Triggered runs go to the engine (mage_ai/streaming/trigger_run.py), or to Python with
    the reason in the run's log."""

    def prepared(self, command):
        from mage_ai.streaming.trigger_run import Prepared

        return Prepared(command, dict(PATH='/usr/bin:/bin'))

    def execute(self, runtime, prepare):
        from mage_ai.streaming import trigger_run

        logged = []
        pipeline = Pipeline.get(self.pipeline.uuid, repo_path=self.repo_path)
        executor = StreamingPipelineExecutor(pipeline)
        seen = {}

        def get_source(config, **kwargs):
            seen.update(config=config)
            return FakeSource()

        with patch.dict('os.environ', {'MAGE_STREAM_RUNTIME': runtime}), \
                patch.object(trigger_run, 'prepare', side_effect=prepare), \
                patch('mage_ai.streaming.sources.source_factory.SourceFactory.get_source',
                      side_effect=get_source), \
                patch('mage_ai.streaming.sinks.sink_factory.SinkFactory.get_sink',
                      return_value=FakeSink()), \
                patch('mage_ai.data_preparation.logging.logger.DictLogger.info',
                      side_effect=lambda message, **_: logged.append(message)):
            try:
                executor.execute(retry_config=dict(retries=0))
            except Exception as error:
                logged.append(f'raised: {error}')
        return logged, seen

    def test_a_pipeline_the_engine_runs_runs_there(self):
        command = ['sh', '-c', 'echo "Listening on 127.0.0.1:1"; echo "batch done"']
        logged, seen = self.execute('auto', lambda *a, **k: self.prepared(command))
        self.assertIn('batch done', logged)
        self.assertTrue(any('runs on the engine' in line for line in logged))
        self.assertEqual(seen, {})

    def test_a_pipeline_the_engine_cannot_run_runs_on_python_with_the_reason(self):
        from mage_ai.streaming.trigger_run import EngineUnavailable

        def unavailable(*args, **kwargs):
            raise EngineUnavailable(['Block x: the kinesis sink has no engine connector.'])

        logged, seen = self.execute('auto', unavailable)
        self.assertEqual(seen['config']['consumer_group'], 'scoring')
        self.assertTrue(any('runs on Python' in line and 'kinesis' in line for line in logged))

        logged, seen = self.execute('engine', unavailable)
        self.assertEqual(seen, {})
        self.assertTrue(any('MAGE_STREAM_RUNTIME is engine' in line for line in logged))

    def test_missing_variables_fail_the_run_without_python(self):
        # Python read them as None and failed with an error about something else (I-1073).
        from mage_ai.streaming.trigger_run import MissingVariables

        def missing(*args, **kwargs):
            raise MissingVariables('... are not set: KAFKA_BOOTSTRAP. Set them ...')

        logged, seen = self.execute('auto', missing)
        self.assertEqual(seen, {}, 'the run must not fall back to Python')
        self.assertTrue(any(line.startswith('raised:') and 'KAFKA_BOOTSTRAP' in line
                            for line in logged), f'the run should fail naming it: {logged}')

    def test_the_variables_check_names_what_is_missing(self):
        import json
        import tempfile

        from mage_ai.streaming.trigger_run import MissingVariables, require_variables

        with tempfile.TemporaryDirectory() as box:
            Path(box, 'service.json').write_text(json.dumps({'environment': [
                {'name': 'KAFKA_BOOTSTRAP', 'required': True},
                {'name': 'OPTIONAL_ONE', 'required': False},
                {'name': 'FROM_VAULT', 'required': True, 'source': 'vault'},
            ]}))
            require_variables(Path(box), {'KAFKA_BOOTSTRAP': 'broker:9092'})
            with self.assertRaises(MissingVariables) as raised:
                require_variables(Path(box), {})
        message = str(raised.exception)
        self.assertIn('KAFKA_BOOTSTRAP', message)
        self.assertNotIn('OPTIONAL_ONE', message, 'optional variables are not required')
        self.assertNotIn('FROM_VAULT', message, 'the engine fetches variables with a source')

    def test_an_engine_that_fails_fails_the_run(self):
        command = ['sh', '-c', 'echo "cannot connect"; exit 3']
        logged, _ = self.execute('auto', lambda *a, **k: self.prepared(command))
        self.assertIn('cannot connect', logged)
        self.assertTrue(any('exit code 3' in line for line in logged))

    def test_the_editor_runs_on_the_engine_with_development_positions(self):
        import json

        from mage_ai.pipeline_services import engine, local_run

        fake = Path(self.repo_path) / 'fake-engine'
        fake.write_text('#!/bin/sh\necho "engine says hello"\n')
        fake.chmod(0o755)
        printed = []

        class Output:
            def write(self, text):
                printed.append(text)

        pipeline = Pipeline.get(self.pipeline.uuid, repo_path=self.repo_path)
        with patch.object(engine, 'engine_paths', return_value=[fake]), \
                patch.object(local_run, '_validate'), \
                patch('mage_ai.streaming.sources.source_factory.SourceFactory.get_source') \
                as python_source:
            pipeline.execute_sync(
                build_block_output_stdout=lambda block_uuid, **kwargs: Output(),
                retry_config=dict(retries=0), development_user='Ada Lovelace',
            )
        python_source.assert_not_called()
        output = ''.join(printed)
        self.assertIn('engine says hello', output)
        self.assertIn('the group scoring keeps its position', output)
        box = Path(self.repo_path) / '.mage' / 'dev-exec' / self.pipeline.uuid / '0' / 'box'
        manifest = json.loads((box / 'service.json').read_text())
        source = manifest['pipelines'][0]['stream']['source']['config']
        self.assertEqual(source['consumer_group'], 'scoring-dev-ada-lovelace')
        # Production's trigger folder is untouched.
        self.assertFalse((Path(self.repo_path) / '.mage' / 'triggers' / self.pipeline.uuid)
                         .exists())

    def test_prepare_exports_the_pipeline_and_follows_this_process(self):
        import os

        from mage_ai.pipeline_services import engine, local_run
        from mage_ai.streaming import trigger_run

        fake = Path(self.repo_path) / 'fake-engine'
        fake.write_text('#!/bin/sh\nexit 0\n')
        fake.chmod(0o755)
        with patch.object(engine, 'engine_paths', return_value=[fake]), \
                patch.object(local_run, '_validate'):
            first = trigger_run.prepare(self.repo_path, self.pipeline.uuid)
            # A second run at once (executor_count) gets a slot of its own.
            second = trigger_run.prepare(self.repo_path, self.pipeline.uuid)
            folder = Path(self.repo_path) / '.mage' / 'triggers' / self.pipeline.uuid
            self.assertEqual(first.command, [str(fake), 'serve'])
            self.assertEqual(first.env['MAGE_SERVICE_PARENT_PID'], str(os.getpid()))
            self.assertTrue((folder / '0' / 'box' / 'service.json').is_file())
            self.assertEqual(first.env['MAGE_SERVICE_DATA'], str(folder / '0' / 'data'))
            self.assertEqual(second.env['MAGE_SERVICE_DATA'], str(folder / '1' / 'data'))
            # A run that ends gives its slot, and its positions, to the next.
            first.lock.close()
            third = trigger_run.prepare(self.repo_path, self.pipeline.uuid)
            self.assertEqual(third.env['MAGE_SERVICE_DATA'], str(folder / '0' / 'data'))
            second.lock.close()
            third.lock.close()


class AsyncSourceTest(StreamRunCase):
    def test_a_source_that_reads_async_runs_without_an_event_loop(self):
        """
        A stream run starts with no event loop. Python 3.12 made one in get_event_loop();
        3.14 raises RuntimeError, so a source that reads with read_async failed at once
        there (Linux campaign).
        """
        self.pipeline = Pipeline.create(
            'async_source', repo_path=self.repo_path, pipeline_type=PipelineType.STREAMING,
        )
        self.addCleanup(self.pipeline.delete)
        source = self.add('source', 'data_loader', 'connector_type: kafka\n',
                          language=BlockLanguage.YAML)
        self.add('sink', 'data_exporter', 'connector_type: dummy\nname: sink\n',
                 upstream=[source], language=BlockLanguage.YAML)
        asyncio.set_event_loop(None)
        _, sinks = self.run_pipeline(['sink'], source=AsyncFakeSource())
        self.assertEqual(sinks['sink'].batches, [[dict(id=1)], [dict(id=2)]])


class EngineChoiceTest(unittest.TestCase):
    """I-693: an engine built without a pipeline's connectors is passed over."""

    def test_the_first_engine_that_validates_runs_the_pipeline(self):
        from mage_ai.pipeline_services import local_run
        from mage_ai.streaming import trigger_run

        def validate(binary, env):
            if binary == 'old':
                raise local_run.LocalRunError('old: built without Kafka')

        with patch.object(local_run, '_validate', side_effect=validate):
            self.assertEqual(trigger_run._first_engine(['old', 'full'], {}), 'full')
            with self.assertRaises(trigger_run.EngineUnavailable) as raised:
                trigger_run._first_engine(['old'], {})
        self.assertEqual(raised.exception.problems, ['old: built without Kafka'])

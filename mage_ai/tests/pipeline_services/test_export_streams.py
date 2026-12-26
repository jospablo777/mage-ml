"""
mage export service with streaming pipelines: the YAML source and sinks become the stream's
connectors in the manifest, secrets stay references, and what services cannot run yet stops
the export with a reason.
"""
import json
import os
import shutil
import subprocess
import tempfile
import textwrap
from pathlib import Path

from mage_ai.data_preparation.models.block import Block
from mage_ai.data_preparation.models.constants import PipelineType
from mage_ai.data_preparation.models.pipeline import Pipeline
from mage_ai.pipeline_services import export
from mage_ai.tests.pipeline_services.test_export import (
    STREAM_SERVICE_BINARY as SERVICE_BINARY,
)
from mage_ai.tests.pipeline_services.test_export import ExportTestCase

SOURCE = '''
    connector_type: kafka
    bootstrap_server: "{{ env_var('KAFKA_BOOTSTRAP') }}"
    topic: orders
    consumer_group: orders-clean
    auto_offset_reset: earliest
    batch_size: 250
    timeout_ms: 200
    security_protocol: SASL_SSL
    sasl_config:
      mechanism: PLAIN
      username: "{{ env_var('KAFKA_USER') }}"
      password: "{{ env_var('KAFKA_PASSWORD') }}"
'''
CLEAN = '''
    from typing import Dict, List

    @transformer
    def clean(messages: List[Dict], *args, **kwargs):
        return [m for m in messages if m.get('amount') is not None]
'''
SINK = '''
    connector_type: kafka
    bootstrap_server: "{{ env_var('KAFKA_BOOTSTRAP') }}"
    topic: orders_clean
'''
PRINT = '''
    connector_type: dummy
    print_msg: true
'''


class StreamExportTestCase(ExportTestCase):
    def setUp(self):
        super().setUp()
        self.pipeline = Pipeline.create(
            f'{self._testMethodName}_stream', pipeline_type=PipelineType.STREAMING,
            repo_path=self.repo_path,
        )
        self.addCleanup(self.pipeline.delete)

    def add(self, name, kind, code, upstream=(), language='python', **kwargs):
        block = Block.create(
            f'{self.pipeline.uuid}_{name}', kind, self.repo_path, language=language,
            pipeline=self.pipeline, **kwargs,
        )
        Path(block.file_path).write_text(textwrap.dedent(code))
        self.pipeline.add_block(block, upstream_block_uuids=[b.uuid for b in upstream])
        return block

    def stream(self, source=SOURCE, transformer=CLEAN, sink=SINK, source_language='yaml'):
        source_block = self.add('source', 'data_loader', source, language=source_language)
        upstream = source_block
        if transformer is not None:
            upstream = self.add('clean', 'transformer', transformer, upstream=[source_block])
        self.add('sink', 'data_exporter', sink, upstream=[upstream], language='yaml')
        return source_block

    def problems(self) -> str:
        with self.assertRaises(export.ExportError) as caught:
            export.capture(self.repo_path, [self.pipeline.uuid])
        return str(caught.exception)


class StreamManifestTest(StreamExportTestCase):
    def test_a_kafka_stream_becomes_the_manifest_stream(self):
        self.stream()
        printer = self.add(
            'print', 'data_exporter', PRINT, upstream=[self.pipeline.get_block(
                f'{self.pipeline.uuid}_clean')], language='yaml',
        )

        captured = export.capture(self.repo_path, [self.pipeline.uuid])

        [pipeline] = captured.manifest['pipelines']
        uuid = self.pipeline.uuid
        self.assertEqual(pipeline['triggers'], [])
        self.assertEqual([b['uuid'] for b in pipeline['blocks']], [f'{uuid}_clean'])
        self.assertEqual(pipeline['blocks'][0]['upstream'], [])
        stream = pipeline['stream']
        self.assertEqual(stream['batch'], dict(max_records=250, max_wait_ms=200))
        self.assertEqual(stream['source']['name'], f'{uuid}_source')
        self.assertEqual(stream['source']['kind'], 'kafka')
        source = stream['source']['config']
        self.assertEqual(source['topic'], 'orders')
        self.assertEqual(source['consumer_group'], 'orders-clean')
        self.assertNotIn('batch_size', source)
        self.assertNotIn('connector_type', source)
        self.assertEqual(
            source['sasl_config']['password'], {'$parts': [{'env': 'KAFKA_PASSWORD'}]},
        )
        sinks = {s['name']: s for s in stream['sinks']}
        self.assertEqual(sinks[f'{uuid}_sink']['after'], f'{uuid}_clean')
        self.assertEqual(sinks[f'{uuid}_sink']['config']['topic'], 'orders_clean')
        self.assertEqual(sinks[printer.uuid], dict(
            name=printer.uuid, kind='stdout', config={}, after=f'{uuid}_clean',
        ))
        self.assertTrue(captured.needs_kafka)

    def test_a_runs_variables_fill_the_stream_settings(self):
        """A triggered or editor run on the engine read its blocks' settings without the
        run's variables: {{ variables('topic') }} became the topic "None" (I-727)."""
        source = SOURCE.replace('topic: orders', "topic: \"{{ variables('topic') }}\"")
        sink = SINK.replace('topic: orders_clean', "topic: \"{{ variables('out') }}\"")
        self.stream(source=source, sink=sink)
        self.pipeline.variables = dict(topic='from_the_pipeline', out='kept')
        self.pipeline.save()

        captured = export.capture(self.repo_path, [self.pipeline.uuid],
                                  variables=dict(topic='from_the_run'))

        stream = captured.manifest['pipelines'][0]['stream']
        self.assertEqual(stream['source']['config']['topic'], 'from_the_run')
        self.assertEqual(stream['sinks'][0]['config']['topic'], 'kept')
        default = export.capture(self.repo_path, [self.pipeline.uuid])
        self.assertEqual(
            default.manifest['pipelines'][0]['stream']['source']['config']['topic'],
            'from_the_pipeline',
        )

    def test_secret_fields_are_for_sample_capture_and_not_a_connector_setting(self):
        self.stream(source=SOURCE + '    secret_fields: [customer.email]\n')

        captured = export.capture(self.repo_path, [self.pipeline.uuid])

        source = captured.manifest['pipelines'][0]['stream']['source']['config']
        self.assertNotIn('secret_fields', source)
        self.assertEqual(source['topic'], 'orders')

    def test_the_app_summary_shows_what_the_stream_reads_and_writes(self):
        from mage_ai.pipeline_services.exports import summary

        self.stream()

        [pipeline] = summary(export.capture(self.repo_path, [self.pipeline.uuid]), None)[
            'pipelines']

        uuid = self.pipeline.uuid
        self.assertEqual(pipeline['stream'], dict(
            source=dict(after=None, kind='kafka', name=f'{uuid}_source', topics=['orders']),
            sinks=[dict(after=f'{uuid}_clean', kind='kafka', name=f'{uuid}_sink',
                        topics=['orders_clean'])],
        ))

    def test_connector_variables_never_reach_the_blocks(self):
        """used_by decides what reaches block processes; connectors are listed apart."""
        self.stream()

        captured = export.capture(self.repo_path, [self.pipeline.uuid])

        variables = {v['name']: v for v in captured.manifest['environment']}
        password = variables['KAFKA_PASSWORD']
        self.assertEqual(password['used_by'], [])
        self.assertTrue(password['secret'])
        self.assertTrue(password['required'])
        self.assertEqual(sorted(variables['KAFKA_BOOTSTRAP']['connectors']), [
            f'{self.pipeline.uuid}_sink', f'{self.pipeline.uuid}_source',
        ])

    def test_the_yaml_files_count_in_the_digest_but_are_not_copied(self):
        self.stream()
        first = export.capture(self.repo_path, [self.pipeline.uuid])
        source = Path(self.pipeline.get_block(f'{self.pipeline.uuid}_source').file_path)
        source.write_text(source.read_text().replace('orders-clean', 'orders-clean-2'))

        second = export.capture(self.repo_path, [self.pipeline.uuid])

        self.assertNotIn(source.resolve(), second.files)
        self.assertNotEqual(
            first.manifest['service']['source_sha256'],
            second.manifest['service']['source_sha256'],
        )

    def test_a_stream_without_transformers_writes_the_source_messages(self):
        self.stream(transformer=None)

        captured = export.capture(self.repo_path, [self.pipeline.uuid])

        [pipeline] = captured.manifest['pipelines']
        self.assertEqual(pipeline['blocks'], [])
        self.assertNotIn('after', pipeline['stream']['sinks'][0])

    def test_the_image_builds_the_engine_with_kafka(self):
        self.stream()
        out = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, out, True)

        export.write(export.capture(self.repo_path, [self.pipeline.uuid]), str(out), force=True)

        dockerfile = (out / 'Dockerfile').read_text()
        self.assertIn('--features mage-service/kafka', dockerfile)
        self.assertIn('cmake g++ make', dockerfile)
        # librdkafka links statically: the runtime stage installs no library for it.
        runtime = dockerfile.split('AS build', 1)[1].split('\nFROM ', 1)[1]
        self.assertNotIn('libcurl', runtime)
        manifest = json.loads((out / 'service.json').read_text())
        self.assertEqual(manifest['pipelines'][0]['stream']['source']['kind'], 'kafka')

    def test_a_stream_service_installs_only_what_its_blocks_import(self):
        """
        Stream blocks pass JSON messages: pandas, pyarrow and NumPy (about 300 MB of the image)
        go in only when a block imports them.
        """
        self.stream()
        plain = export.capture(self.repo_path, [self.pipeline.uuid]).requirements
        self.assertFalse({'pandas', 'pyarrow', 'numpy'} & set(plain), plain)

        clean = Path(self.pipeline.get_block(f'{self.pipeline.uuid}_clean').file_path)
        clean.write_text('import pandas as pd\n' + clean.read_text())
        with_pandas = export.capture(self.repo_path, [self.pipeline.uuid]).requirements
        self.assertIn('pandas', with_pandas)

    def test_the_engine_accepts_the_exported_stream(self):
        if not SERVICE_BINARY.is_file():
            self.skipTest('needs the mage-service binary (cargo build)')
        self.stream()
        out = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, out, True)
        export.write(export.capture(self.repo_path, [self.pipeline.uuid]), str(out), force=True)

        result = subprocess.run(
            [str(SERVICE_BINARY), 'validate'], capture_output=True, text=True, timeout=60,
            env=dict(os.environ, MAGE_SERVICE_DIR=str(out)),
        )

        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)


class ExactlyOnceExportTest(StreamExportTestCase):
    """delivery: exactly_once on a Kafka source (I-36)."""

    def test_kafka_to_kafka_exports_exactly_once(self):
        self.stream(source=SOURCE + '    delivery: exactly_once\n')

        captured = export.capture(self.repo_path, [self.pipeline.uuid])

        [pipeline] = captured.manifest['pipelines']
        self.assertEqual(pipeline['stream']['delivery'], 'exactly_once')
        self.assertNotIn('delivery', pipeline['stream']['source']['config'])
        self.assertTrue(any('writes exactly once' in note for note in captured.notes))

    def test_at_least_once_leaves_the_manifest_as_it_was(self):
        self.stream(source=SOURCE + '    delivery: at_least_once\n')

        [pipeline] = export.capture(self.repo_path, [self.pipeline.uuid]).manifest['pipelines']

        self.assertNotIn('delivery', pipeline['stream'])

    def test_a_sink_that_is_not_kafka_or_postgres_is_refused(self):
        self.stream(source=SOURCE + '    delivery: exactly_once\n', sink=PRINT)
        self.assertIn('needs every sink, dead letters included, to be Kafka', self.problems())

    def test_kafka_to_postgres_exports_exactly_once(self):
        self.stream(source=SOURCE + '    delivery: exactly_once\n', sink=self.POSTGRES)

        captured = export.capture(self.repo_path, [self.pipeline.uuid])

        [pipeline] = captured.manifest['pipelines']
        self.assertEqual(pipeline['stream']['delivery'], 'exactly_once')
        self.assertTrue(any('one PostgreSQL transaction' in note and 'mageml_stream_positions'
                            in note for note in captured.notes), captured.notes)

    POSTGRES = '''
connector_type: postgres
host: db
port: 5432
database: shop
username: writer
password: "{{ env_var('PG_PASSWORD') }}"
schema: public
table: scores
'''

    ICEBERG = '''
connector_type: iceberg
catalog:
  uri: https://catalog.example.com
table: lake.scores
'''

    def test_kafka_to_one_iceberg_table_exports_exactly_once(self):
        self.stream(source=SOURCE + '    delivery: exactly_once\n', sink=self.ICEBERG)

        captured = export.capture(self.repo_path, [self.pipeline.uuid])

        [pipeline] = captured.manifest['pipelines']
        self.assertEqual(pipeline['stream']['delivery'], 'exactly_once')
        self.assertTrue(any('table properties' in note for note in captured.notes),
                        captured.notes)

    def test_two_iceberg_outputs_cannot_commit_exactly_once(self):
        self.stream(source=SOURCE + '    delivery: exactly_once\n', sink=self.ICEBERG)
        clean = self.pipeline.get_block(f'{self.pipeline.uuid}_clean')
        self.add('more', 'data_exporter', self.ICEBERG, upstream=[clean], language='yaml')
        self.assertIn('one Iceberg sink and no dead letters', self.problems())

    def test_a_window_exports_exactly_once(self):
        source = self.add('source', 'data_loader', SOURCE + '    delivery: exactly_once\n',
                          language='yaml')
        window = self.add('window', 'transformer', WindowExportTest.WINDOW, upstream=[source],
                          language='yaml')
        self.add('totals', 'data_exporter', SINK, upstream=[window], language='yaml')

        [pipeline] = export.capture(self.repo_path, [self.pipeline.uuid]).manifest['pipelines']

        self.assertEqual(pipeline['stream']['delivery'], 'exactly_once')
        self.assertEqual([b['language'] for b in pipeline['blocks']], ['window'])

    def test_an_unknown_delivery_is_refused(self):
        self.stream(source=SOURCE + '    delivery: once\n')
        self.assertIn("delivery is at_least_once or exactly_once, not 'once'", self.problems())


class WebhookExportTest(StreamExportTestCase):
    def test_a_webhook_source_becomes_the_engines_http_source(self):
        self.stream(source='''
            connector_type: webhook
            answer_within_seconds: 10
            signature:
              header: X-Hub-Signature-256
              prefix: "sha256="
              secret: "{{ env_var('WEBHOOK_SECRET') }}"
        ''')
        out = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, out, True)

        captured = export.capture(self.repo_path, [self.pipeline.uuid])
        export.write(captured, str(out), force=True)

        source = captured.manifest['pipelines'][0]['stream']['source']
        self.assertEqual(source['kind'], 'http')
        self.assertEqual(source['config']['signature']['secret'],
                         {'$parts': [{'env': 'WEBHOOK_SECRET'}]})
        secret = next(v for v in captured.manifest['environment'] if v['name'] == 'WEBHOOK_SECRET')
        self.assertTrue(secret['secret'])
        self.assertEqual(secret['used_by'], [])
        if SERVICE_BINARY.is_file():
            result = subprocess.run(
                [str(SERVICE_BINARY), 'validate'], capture_output=True, text=True, timeout=60,
                env=dict(os.environ, MAGE_SERVICE_DIR=str(out)),
            )
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def test_an_amplitude_source_dedupes_by_the_events_uuid(self):
        self.stream(source='connector_type: amplitude\n')
        captured = export.capture(self.repo_path, [self.pipeline.uuid])
        source = captured.manifest['pipelines'][0]['stream']['source']
        self.assertEqual(source['kind'], 'http')
        self.assertEqual(source['config'], {'idempotency_key_field': 'uuid'})

    def test_a_webhook_key_field_must_name_a_field(self):
        self.stream(source='connector_type: webhook\nidempotency_key_field: ""\n')
        self.assertIn('idempotency_key_field must name a field', self.problems())

    def test_a_signature_secret_in_the_file_is_refused(self):
        self.stream(source='connector_type: webhook\nsignature:\n  secret: shh\n')
        self.assertIn('signature.secret is written in the file', self.problems())


class HttpSinkExportTest(StreamExportTestCase):
    def test_an_http_sink_exports_with_its_headers_as_references(self):
        self.stream(sink='''
            connector_type: http
            url: https://hooks.example.com/orders
            format: ndjson
            headers:
              Authorization: "Bearer {{ env_var('HOOK_TOKEN') }}"
              X-Source: mageml
        ''')

        captured = export.capture(self.repo_path, [self.pipeline.uuid])

        [sink] = captured.manifest['pipelines'][0]['stream']['sinks']
        self.assertEqual(sink['kind'], 'http')
        self.assertEqual(sink['config']['headers']['Authorization'],
                         {'$parts': ['Bearer ', {'env': 'HOOK_TOKEN'}]})
        self.assertEqual(sink['config']['headers']['X-Source'], 'mageml')
        token = next(v for v in captured.manifest['environment'] if v['name'] == 'HOOK_TOKEN')
        self.assertEqual(token['used_by'], [])

    def test_a_credential_header_written_in_the_file_is_refused(self):
        self.stream(sink='''
            connector_type: http
            url: https://hooks.example.com/orders
            headers:
              Authorization: Bearer abc123
        ''')
        self.assertIn('the Authorization header is written in the file', self.problems())


class FeastSinkExportTest(StreamExportTestCase):
    def test_a_feast_sink_exports_its_push_source(self):
        self.stream(sink='''
            connector_type: feast
            url: http://feast:6566
            push_source_name: customer_features_push
            to: online_and_offline
        ''')

        [sink] = export.capture(self.repo_path, [self.pipeline.uuid]).manifest[
            'pipelines'][0]['stream']['sinks']

        self.assertEqual(sink['kind'], 'feast')
        self.assertEqual(sink['config'], dict(
            url='http://feast:6566', push_source_name='customer_features_push',
            to='online_and_offline',
        ))

    def test_a_feast_sink_needs_its_push_source(self):
        self.stream(sink='connector_type: feast\nurl: http://feast:6566\n')
        self.assertIn('a Feast sink needs push_source_name', self.problems())


class AmplitudeSinkExportTest(StreamExportTestCase):
    def test_an_amplitude_sink_exports_its_key_from_the_environment(self):
        self.stream(sink='''
            connector_type: amplitude
            api_key: "{{ env_var('AMPLITUDE_API_KEY') }}"
            region: eu
            event_type: Order Completed
            columns:
              user_id: customer_id
              time: ordered_at
            key_columns: [order_id]
        ''')

        captured = export.capture(self.repo_path, [self.pipeline.uuid])
        [sink] = captured.manifest['pipelines'][0]['stream']['sinks']

        self.assertEqual(sink['kind'], 'amplitude')
        self.assertEqual(sink['config'], dict(
            api_key={'$parts': [{'env': 'AMPLITUDE_API_KEY'}]}, region='EU',
            event_type='Order Completed',
            columns=dict(user_id='customer_id', time='ordered_at'), key_columns=['order_id'],
        ))
        self.assertIn('AMPLITUDE_API_KEY', [v['name'] for v in captured.manifest['environment']])

    def test_an_amplitude_sink_refuses_a_written_key_and_unknown_columns(self):
        self.stream(sink='''
            connector_type: amplitude
            api_key: abc123
            region: APAC
            columns:
              email: customer_email
        ''')
        problems = self.problems()
        self.assertIn('api_key is written in the file', problems)
        self.assertIn('region is US or EU', problems)
        self.assertIn('columns maps user_id, device_id, time or insert_id', problems)


class DeadLetterExportTest(StreamExportTestCase):
    DEAD = '''
        connector_type: kafka
        bootstrap_server: "{{ env_var('KAFKA_BOOTSTRAP') }}"
        topic: orders_dead
        dead_letter: true
    '''

    def test_a_sink_marked_dead_letter_becomes_the_streams_dead_letter_sink(self):
        source = self.stream()
        dead = self.add('dead', 'data_exporter', self.DEAD, upstream=[source], language='yaml')

        stream = export.capture(self.repo_path, [self.pipeline.uuid]).manifest[
            'pipelines'][0]['stream']

        self.assertEqual(stream['errors']['dead_letter']['name'], dead.uuid)
        self.assertEqual(stream['errors']['dead_letter']['config']['topic'], 'orders_dead')
        self.assertNotIn('after', stream['errors']['dead_letter'])
        self.assertNotIn('dead_letter', stream['errors']['dead_letter']['config'])
        self.assertEqual([s['name'] for s in stream['sinks']], [f'{self.pipeline.uuid}_sink'])

    def errors(self, extra: str = '', source: str = SOURCE) -> dict:
        block = self.stream(source=source)
        self.add('dead', 'data_exporter', textwrap.dedent(self.DEAD) + textwrap.dedent(extra),
                 upstream=[block], language='yaml')
        return export.capture(self.repo_path, [self.pipeline.uuid]).manifest[
            'pipelines'][0]['stream']['errors']

    def test_dead_letters_are_written_as_they_came(self):
        # A source's own field named data was taken for MageML's envelope.
        self.assertIs(self.errors()['dead_letter']['config']['envelope'], False)

    def test_dead_letters_of_messages_with_metadata_keep_the_envelope(self):
        errors = self.errors(source=SOURCE + '    include_metadata: true\n')
        self.assertNotIn('envelope', errors['dead_letter']['config'])

    def test_the_limit_of_refused_messages_goes_to_the_error_policy(self):
        errors = self.errors('stop_after_refused: 5')
        self.assertEqual(errors['stop_after_refused'], 5)
        self.assertNotIn('stop_after_refused', errors['dead_letter'])
        self.assertNotIn('stop_after_refused', errors['dead_letter']['config'])

    def test_without_a_limit_an_older_engine_reads_the_manifest(self):
        self.assertNotIn('stop_after_refused', self.errors())

    def test_the_limit_of_refused_messages_is_a_number_on_the_dead_letter_sink(self):
        source = self.stream(sink=textwrap.dedent(SINK) + 'stop_after_refused: 3\n')
        self.add('dead', 'data_exporter',
                 textwrap.dedent(self.DEAD) + 'stop_after_refused: many\n',
                 upstream=[source], language='yaml')
        problems = self.problems()
        self.assertIn('stop_after_refused is a number of messages', problems)
        self.assertIn('stop_after_refused goes on the dead-letter sink', problems)

    def test_a_kafka_sinks_key_and_envelope(self):
        self.stream(sink=textwrap.dedent(SINK) + 'key: card.id\nenvelope: false\n')
        [sink] = export.capture(self.repo_path, [self.pipeline.uuid]).manifest[
            'pipelines'][0]['stream']['sinks']
        self.assertEqual((sink['config']['key'], sink['config']['envelope']), ('card.id', False))

    def test_a_kafka_sinks_wrong_key_and_envelope_are_named(self):
        self.stream(sink=textwrap.dedent(SINK) + 'key: [a]\nenvelope: maybe\n')
        problems = self.problems()
        self.assertIn("key is the name of the message's field", problems)
        self.assertIn("envelope is true or false, not 'maybe'", problems)

    def test_the_tests_of_a_stream_block_are_said_to_run_on_samples(self):
        self.stream(transformer=textwrap.dedent(CLEAN) + textwrap.dedent('''
            @test
            def never_true(output, *args):
                assert False
        '''))
        notes = '\n'.join(export.capture(self.repo_path, [self.pipeline.uuid]).notes)
        self.assertIn('its tests (never_true) run on samples only, and the pipeline has none',
                      notes)

    def test_a_stream_has_one_dead_letter_sink(self):
        source = self.stream()
        self.add('dead', 'data_exporter', self.DEAD, upstream=[source], language='yaml')
        self.add('dead2', 'data_exporter', self.DEAD, upstream=[source], language='yaml')
        self.assertIn('has 2 dead-letter sinks', self.problems())


class EventTimeExportTest(StreamExportTestCase):
    def source_with(self, event_time: str) -> str:
        return (textwrap.dedent(SOURCE).strip() + '\n'
                + textwrap.dedent(event_time).strip() + '\n')

    def test_the_sources_event_time_becomes_the_streams_time(self):
        source = self.stream(source=self.source_with('''
            event_time:
              field: created_at
              format: rfc3339
              lateness_seconds: 2.5
        '''))
        self.add('dead', 'data_exporter', DeadLetterExportTest.DEAD, upstream=[source],
                 language='yaml')

        stream = export.capture(self.repo_path, [self.pipeline.uuid]).manifest[
            'pipelines'][0]['stream']

        self.assertEqual(stream['time'], dict(field='created_at', format='rfc3339',
                                              lateness_ms=2500, on_late='dead_letter'))
        self.assertNotIn('event_time', stream['source']['config'])

    def test_event_time_says_what_to_fix(self):
        self.stream(source=self.source_with('''
            event_time:
              format: iso
              lateness_seconds: -1
        '''))
        problems = self.problems()
        self.assertIn('format is one of epoch_ms, epoch_s, rfc3339', problems)
        self.assertIn('lateness_seconds is a number of seconds', problems)
        self.assertIn('late messages go to the dead-letter sink, and the stream has none',
                      problems)

    def test_with_pass_no_dead_letter_sink_is_needed(self):
        self.stream(source=self.source_with('''
            event_time: {on_late: pass}
        '''))
        stream = export.capture(self.repo_path, [self.pipeline.uuid]).manifest[
            'pipelines'][0]['stream']
        self.assertEqual(stream['time'], dict(format='epoch_ms', on_late='pass', lateness_ms=0))

    def test_idle_seconds_moves_a_quiet_partitions_event_time_on(self):
        self.stream(source=self.source_with('''
            event_time: {on_late: pass, idle_seconds: 90}
        '''))
        stream = export.capture(self.repo_path, [self.pipeline.uuid]).manifest[
            'pipelines'][0]['stream']
        self.assertEqual(stream['time']['idle_ms'], 90000)

    def test_idle_seconds_is_more_than_0(self):
        self.stream(source=self.source_with('''
            event_time: {on_late: pass, idle_seconds: 0}
        '''))
        self.assertIn('idle_seconds is a number of seconds, more than 0', self.problems())


class LookupExportTest(StreamExportTestCase):
    LOOKUP = '''
        lookup:
          connection:
            host: db
            database: shop
            username: reader
            password: "{{ env_var('PG_PASSWORD') }}"
          query: SELECT id, name FROM products WHERE id::text = ANY($1)
          key: product_id
          match: id
          into: product
          missing: drop
    '''

    def looked_up(self, lookup_yaml, dead_letter=False):
        source = self.add('source', 'data_loader', SOURCE, language='yaml')
        lookup = self.add('enrich', 'transformer', lookup_yaml, upstream=[source],
                          language='yaml')
        self.add('out', 'data_exporter', SINK, upstream=[lookup], language='yaml')
        if dead_letter:
            self.add('dead', 'data_exporter', textwrap.dedent(SINK) + 'dead_letter: true\n',
                     upstream=[lookup], language='yaml')
        return lookup

    def test_a_yaml_transformer_with_lookup_becomes_a_lookup_block(self):
        lookup = self.looked_up(self.LOOKUP)

        pipeline = export.capture(self.repo_path, [self.pipeline.uuid]).manifest['pipelines'][0]

        [entry] = [b for b in pipeline['blocks'] if b['uuid'] == lookup.uuid]
        self.assertEqual((entry['language'], entry['upstream']), ('lookup', []))
        self.assertEqual(entry['lookup']['key'], 'product_id')
        self.assertEqual(entry['lookup']['missing'], 'drop')
        # The password stays a reference the engine fills in.
        self.assertEqual(entry['lookup']['connection']['password'],
                         {'$parts': [{'env': 'PG_PASSWORD'}]})

    def test_settings_that_cannot_run_are_explained(self):
        self.looked_up(self.LOOKUP
                       .replace('"{{ env_var(\'PG_PASSWORD\') }}"', 'secret')
                       .replace('= ANY($1)', '= 5')
                       .replace('missing: drop', 'missing: later\n          ttl: 5'))
        problems = self.problems()
        for expected in ('password is written in the file', 'reads the keys as $1',
                         'unknown lookup settings ttl', 'missing is one of keep, drop'):
            self.assertIn(expected, problems)

    def test_dead_letters_need_a_dead_letter_sink(self):
        self.looked_up(self.LOOKUP.replace('missing: drop', 'missing: dead_letter'))
        self.assertIn('the stream has no dead-letter sink', self.problems())

    def test_dead_letters_go_to_the_dead_letter_sink(self):
        self.looked_up(self.LOOKUP.replace('missing: drop', 'missing: dead_letter'),
                       dead_letter=True)
        [pipeline] = export.capture(self.repo_path, [self.pipeline.uuid]).manifest['pipelines']
        self.assertIsNotNone(pipeline['stream']['errors'].get('dead_letter'))


class TemporalJoinExportTest(StreamExportTestCase):
    """A lookup of a history table as of each message's time, and the sink that keeps one."""

    looked_up = LookupExportTest.looked_up
    AS_OF = LookupExportTest.LOOKUP.replace(
        'query: SELECT id, name FROM products WHERE id::text = ANY($1)',
        'history: products_history\n          as_of: ordered_at\n          max_wait_seconds: 5',
    )

    def test_a_lookup_as_of_exports_its_history_and_time(self):
        lookup = self.looked_up(self.AS_OF)

        pipeline = export.capture(self.repo_path, [self.pipeline.uuid]).manifest['pipelines'][0]

        [entry] = [b for b in pipeline['blocks'] if b['uuid'] == lookup.uuid]
        self.assertEqual(
            {k: entry['lookup'][k] for k in ('history', 'as_of', 'max_wait_seconds')},
            dict(history='products_history', as_of='ordered_at', max_wait_seconds=5),
        )

    def test_as_of_needs_a_history_and_a_history_no_query(self):
        self.looked_up(self.AS_OF
                       .replace('history: products_history', 'history: products_history\n'
                                '          query: SELECT 1 WHERE $1 IS NULL')
                       .replace('max_wait_seconds: 5', 'max_wait_seconds: -1'))
        problems = self.problems()
        self.assertIn('a query or a history table, not both', problems)
        self.assertIn('max_wait_seconds is a number of seconds', problems)

    def test_the_postgres_sink_keeps_a_history(self):
        sink = '''
connector_type: postgres
host: db
database: shop
username: writer
password: "{{ env_var('PG_PASSWORD') }}"
table: products_history
history:
  key: [id]
'''
        self.stream(sink=sink)
        [pipeline] = export.capture(self.repo_path, [self.pipeline.uuid]).manifest['pipelines']
        self.assertEqual(pipeline['stream']['sinks'][0]['config']['history'], dict(key=['id']))

    def test_a_history_without_a_key_or_with_unique_constraints_is_refused(self):
        self.stream(sink='''
connector_type: postgres
host: db
database: shop
username: writer
password: "{{ env_var('PG_PASSWORD') }}"
table: products_history
unique_constraints: [id]
history:
  time: changed_at
''')
        problems = self.problems()
        self.assertIn("the columns of a row's key", problems)
        self.assertIn('it takes no unique_constraints', problems)


class MirrorExportTest(StreamExportTestCase):
    SINK = '''
connector_type: postgres
host: db
database: shop
username: writer
password: "{{ env_var('PG_PASSWORD') }}"
table: "{_mage_table}"
mirror:
  key: {orders: [order_id], customers: [id]}
  deletes: soft
'''

    def test_a_mirror_exports_its_keys_and_deletes(self):
        self.stream(sink=self.SINK)
        [pipeline] = export.capture(self.repo_path, [self.pipeline.uuid]).manifest['pipelines']
        config = pipeline['stream']['sinks'][0]['config']
        self.assertEqual(config['table'], '{_mage_table}')
        self.assertEqual(config['mirror']['deletes'], 'soft')

    def test_a_mirror_without_a_key_or_with_unique_constraints_is_refused(self):
        self.stream(sink=self.SINK.replace(
            '  key: {orders: [order_id], customers: [id]}\n  deletes: soft',
            '  deletes: archive',
        ) + 'unique_constraints: [id]\n')
        problems = self.problems()
        self.assertIn('mirror is {key: [id], deletes: delete}', problems)
        self.assertIn('mirror deletes is delete or soft', problems)
        self.assertIn('it takes no history or unique_constraints', problems)


class StreamSqlExportTest(StreamExportTestCase):
    """A stream's SQL transformer runs in the engine (its sql feature), without Python."""

    QUERY = """
        SELECT card, amount > threshold AS high
        FROM {{ df_1 }} CROSS JOIN broadcast;
    """

    def picked(self, query, configuration=None, source=SOURCE):
        source = self.add('source', 'data_loader', source, language='yaml')
        pick = self.add('pick', 'transformer', query, upstream=[source], language='sql',
                        configuration=configuration)
        self.add('out', 'data_exporter', SINK, upstream=[pick], language='yaml')
        return pick

    def test_a_sql_transformer_becomes_a_sql_block_of_the_engine(self):
        pick = self.picked(self.QUERY)

        capture_ = export.capture(self.repo_path, [self.pipeline.uuid])

        [entry] = [b for b in capture_.manifest['pipelines'][0]['blocks']
                   if b['uuid'] == pick.uuid]
        self.assertEqual((entry['language'], entry['upstream']), ('sql', []))
        self.assertTrue(entry['file'].endswith('.sql'))
        self.assertIn('sql', capture_.engine_features)
        # Batch SQL runs in the Python worker; a stream's runs in the engine.
        self.assertFalse(capture_.needs_python)

    def test_a_query_grouped_by_a_window_becomes_the_engines_window_block(self):
        pick = self.picked("""
            SELECT card_id, count(*) AS payments, sum(amount) AS total
            FROM {{ df_1 }}
            GROUP BY card_id, TUMBLE(INTERVAL '1 minute')
        """)

        capture_ = export.capture(self.repo_path, [self.pipeline.uuid])

        [entry] = [b for b in capture_.manifest['pipelines'][0]['blocks']
                   if b['uuid'] == pick.uuid]
        self.assertEqual(entry['language'], 'window')
        self.assertEqual(entry['window'], dict(
            key='card_id', key_as='card_id', kind=dict(type='tumbling', size_ms=60000),
            aggregates=[['payments', 'count'], ['total', {'sum': 'amount'}]],
        ))
        self.assertNotIn('sql', capture_.engine_features, 'windows need no SQL engine')

    PATTERN_QUERY = """
        SELECT * FROM {{ df_1 }} MATCH_RECOGNIZE (
          PARTITION BY card_id
          ORDER BY created_at
          MEASURES S.amount AS small_amount, L.amount AS large_amount,
                   MATCH_ROWTIME() AS matched_at
          PATTERN (S L) WITHIN INTERVAL '10' MINUTE
          DEFINE S AS amount < 1, L AS amount > 500
        )
    """

    def test_a_match_recognize_query_becomes_the_engines_pattern_block(self):
        pick = self.picked(self.PATTERN_QUERY)

        capture_ = export.capture(self.repo_path, [self.pipeline.uuid])

        [entry] = [b for b in capture_.manifest['pipelines'][0]['blocks']
                   if b['uuid'] == pick.uuid]
        self.assertEqual(entry['language'], 'pattern')
        self.assertNotIn('order_by', entry)
        self.assertEqual(entry['pattern'], dict(
            key='card_id', key_as='card_id', within_ms=600000,
            steps=[
                dict(name='S', when=[dict(field='amount', op='lt', value=1)], times=1,
                     absent=False),
                dict(name='L', when=[dict(field='amount', op='gt', value=500)], times=1,
                     absent=False),
            ],
            measures=[
                dict(name='small_amount', how='last', step='S', field='amount'),
                dict(name='large_amount', how='last', step='L', field='amount'),
                dict(name='matched_at', how='end'),
            ],
        ))
        self.assertNotIn('sql', capture_.engine_features, 'patterns need no SQL engine')
        self.assertIn("ORDER BY created_at; the stream's event time is the source's timestamp",
                      '\n'.join(capture_.notes))

    def test_a_pattern_query_orders_by_the_streams_event_time(self):
        with_time = (textwrap.dedent(SOURCE).strip()
                     + '\nevent_time:\n  field: at\n  on_late: pass\n')
        self.picked(self.PATTERN_QUERY, source=with_time)
        self.assertIn("orders by created_at, and the stream's event time is at",
                      self.problems())

        self.pipeline.delete()
        self.pipeline = Pipeline.create(
            f'{self._testMethodName}_stream', pipeline_type=PipelineType.STREAMING,
            repo_path=self.repo_path,
        )
        self.picked(self.PATTERN_QUERY.replace('ORDER BY created_at', 'ORDER BY at'),
                    source=with_time)
        export.capture(self.repo_path, [self.pipeline.uuid])

    def test_the_engine_accepts_the_exported_pattern_query(self):
        if not SERVICE_BINARY.is_file():
            self.skipTest('needs the mage-service binary (cargo build)')
        self.picked(self.PATTERN_QUERY.replace(
            'MATCH_ROWTIME() AS matched_at',
            'MATCH_ROWTIME() AS matched_at, COUNT(S.*) AS smalls, AVG(L.amount) AS mean'
        ).replace('PATTERN (S L)', 'PATTERN (S+ L)'))
        out = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, out, True)
        export.write(export.capture(self.repo_path, [self.pipeline.uuid]), str(out), force=True)

        result = subprocess.run(
            [str(SERVICE_BINARY), 'validate'], capture_output=True, text=True, timeout=60,
            env=dict(os.environ, MAGE_SERVICE_DIR=str(out)),
        )
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def test_a_pattern_query_the_engine_cannot_run_is_refused_at_export(self):
        self.picked(self.PATTERN_QUERY.replace('PATTERN (S L)', 'PATTERN (S L | S)'))
        self.assertIn('alternatives and groups are not', self.problems())

    JOIN_QUERY = """
        SELECT o.order_id, p.price, p.name AS product
        FROM {{ df_1 }} AS o
        LEFT JOIN shop.products_history FOR SYSTEM_TIME AS OF o.ordered_at AS p
          ON o.product_id = p.id
    """

    def history_profile(self, profile='default', password="{{ env_var('PG_PASSWORD') }}",
                        method='direct'):
        (Path(self.repo_path) / 'io_config.yaml').write_text(textwrap.dedent(f'''
            version: 0.1.1
            {profile}:
              POSTGRES_CONNECTION_METHOD: {method}
              POSTGRES_HOST: "{{{{ env_var('PG_HOST') }}}}"
              POSTGRES_PORT: 5432
              POSTGRES_DBNAME: shop
              POSTGRES_USER: reader
              POSTGRES_PASSWORD: "{password}"
        '''))

    def test_a_temporal_join_reads_its_history_through_the_blocks_profile(self):
        self.history_profile('history_db')
        pick = self.picked(self.JOIN_QUERY,
                           configuration=dict(data_provider_profile='history_db'))

        captured = export.capture(self.repo_path, [self.pipeline.uuid])

        [entry] = [b for b in captured.manifest['pipelines'][0]['blocks']
                   if b['uuid'] == pick.uuid]
        self.assertEqual(entry['language'], 'sql')
        self.assertIn('sql', captured.engine_features)
        joins = entry['joins']
        self.assertEqual(
            ' '.join(joins['query'].split()),
            'SELECT o.order_id, p.price, p.name AS product FROM messages AS o '
            'LEFT JOIN __mage_join_0 AS p ON o.__mage_row = p.__mage_row',
        )
        self.assertEqual(joins['tables'], [dict(name='__mage_join_0', lookup=dict(
            connection=dict(
                host={'$parts': [{'env': 'PG_HOST'}]}, port=5432, database='shop',
                username='reader', password={'$parts': [{'env': 'PG_PASSWORD'}]},
            ),
            history='shop.products_history', key='product_id', match='id', as_of='ordered_at',
        ))])
        password = next(v for v in captured.manifest['environment']
                        if v['name'] == 'PG_PASSWORD')
        self.assertTrue(password['secret'])

    def test_the_engine_accepts_the_exported_temporal_join(self):
        if not SERVICE_BINARY.is_file():
            self.skipTest('needs the mage-service binary (cargo build)')
        self.history_profile()
        self.picked(self.JOIN_QUERY.replace('o.ordered_at', 'PROCTIME()'))
        out = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, out, True)
        export.write(export.capture(self.repo_path, [self.pipeline.uuid]), str(out), force=True)

        result = subprocess.run(
            [str(SERVICE_BINARY), 'validate'], capture_output=True, text=True, timeout=60,
            env=dict(os.environ, MAGE_SERVICE_DIR=str(out)),
        )
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def test_a_temporal_join_says_what_to_fix(self):
        cases = [
            (self.JOIN_QUERY, None, 'there is no profile default'),
            (self.JOIN_QUERY.replace('LEFT JOIN', 'RIGHT JOIN'), 'default',
             'RIGHT JOIN ... FOR SYSTEM_TIME is not built'),
            (self.JOIN_QUERY.replace('o.ordered_at', "'2026-11-01'"), 'default',
             "AS OF '2026-11-01' is not built"),
            (self.JOIN_QUERY.replace('o.product_id = p.id', 'o.product_id = p.id AND o.live'),
             'default', "test the messages' columns in WHERE"),
            (self.JOIN_QUERY.replace('o.product_id = p.id', 'o.product_id = q.id'), 'default',
             'name the key as o.<field> = p.<column>'),
        ]
        for query, profile, expected in cases:
            with self.subTest(expected):
                self.pipeline.delete()
                self.pipeline = Pipeline.create(
                    f'{self._testMethodName}_stream', pipeline_type=PipelineType.STREAMING,
                    repo_path=self.repo_path,
                )
                io_config = Path(self.repo_path) / 'io_config.yaml'
                if profile:
                    self.history_profile(profile)
                elif io_config.exists():
                    io_config.unlink()
                self.picked(query)
                self.assertIn(expected, self.problems())

    def test_a_profile_with_a_written_password_or_a_tunnel_is_refused(self):
        self.history_profile(password='hunter2', method='ssh_tunnel')
        self.picked(self.JOIN_QUERY)
        problems = self.problems()
        self.assertIn('writes POSTGRES_PASSWORD in io_config.yaml', problems)
        self.assertIn('connects by ssh_tunnel', problems)

    def test_declared_columns_go_to_the_engine(self):
        pick = self.picked('SELECT card, amount FROM messages',
                           configuration=dict(columns=dict(amount='float', card='text')))
        [entry] = [b for b in export.capture(self.repo_path, [self.pipeline.uuid])
                   .manifest['pipelines'][0]['blocks'] if b['uuid'] == pick.uuid]
        self.assertEqual(entry['configuration'],
                         dict(columns=dict(amount='float', card='text')))

    def test_a_declared_type_that_is_not_one_is_explained(self):
        self.picked('SELECT amount FROM messages',
                    configuration=dict(columns=dict(amount='money')))
        self.assertIn('a type is text, integer, float, boolean or json', self.problems())

    def test_other_references_are_explained(self):
        self.picked('SELECT * FROM {{ df_2 }} JOIN {{ variables("x") }}')
        problems = self.problems()
        self.assertIn('{{ df_2 }}', problems)
        self.assertIn('reads the table messages (also {{ df_1 }}) and broadcast', problems)

    def test_a_query_the_engine_cannot_run_is_refused_at_export(self):
        self.picked('SELECT * FROM messages WHERE amount > (SELECT threshold FROM broadcast)')
        self.assertIn('services do not run comparisons with a subquery', self.problems())


class WindowExportTest(StreamExportTestCase):
    WINDOW = '''
        window:
          key: card_id
          type: hopping
          size_seconds: 60
          slide_seconds: 30
          aggregate:
            payments: count
            total: {sum: amount}
            shops: {distinct: shop_id}
    '''

    def windowed(self, window_yaml):
        source = self.add('source', 'data_loader', SOURCE, language='yaml')
        window = self.add('window', 'transformer', window_yaml, upstream=[source],
                          language='yaml')
        self.add('totals', 'data_exporter', SINK, upstream=[window], language='yaml')
        return window

    def test_a_yaml_transformer_with_window_becomes_a_window_block(self):
        window = self.windowed(self.WINDOW)

        pipeline = export.capture(self.repo_path, [self.pipeline.uuid]).manifest['pipelines'][0]

        [entry] = [b for b in pipeline['blocks'] if b['uuid'] == window.uuid]
        self.assertEqual(entry['language'], 'window')
        self.assertEqual(entry['upstream'], [])
        self.assertEqual(entry['window'], dict(
            key='card_id', kind=dict(type='hopping', size_ms=60000, slide_ms=30000),
            aggregates=[['payments', 'count'], ['total', {'sum': 'amount'}],
                        ['shops', {'distinct': 'shop_id'}]],
        ))

    def test_an_export_with_a_window_is_written(self):
        window = self.windowed(self.WINDOW)
        out = Path(self.repo_path, 'exported_window')

        export.write(export.capture(self.repo_path, [self.pipeline.uuid]), str(out), force=True)

        self.assertRegex((out / 'report.txt').read_text(), rf'window +transformer +{window.uuid}')

    def test_a_window_says_what_to_fix(self):
        self.windowed('''
            window:
              type: hopping
              size_seconds: 60
              slide_seconds: 25
              aggregate:
                key: count
                p90: {percentile: amount}
        ''')
        problems = self.problems()
        self.assertIn("a hopping window's size is a whole number of slides", problems)
        self.assertIn('key is a field of every window result', problems)
        self.assertIn('aggregate p90 is count, or one of sum, min, max, avg, distinct', problems)


class PatternExportTest(StreamExportTestCase):
    PATTERN = '''
        pattern:
          key: card_id
          within_seconds: 600
          steps:
            - name: small
              where: {amount: {lt: 1}}
            - name: large
              where: {amount: {gt: 500, le: 10000}, currency: EUR}
              without: {type: dispute}
            - name: refunded
              where: {type: refund}
              absent: true
          without: {type: {in: [card_reset, card_blocked]}}
    '''

    def patterned(self, pattern_yaml):
        source = self.add('source', 'data_loader', SOURCE, language='yaml')
        pattern = self.add('pattern', 'transformer', pattern_yaml, upstream=[source],
                           language='yaml')
        self.add('alerts', 'data_exporter', SINK, upstream=[pattern], language='yaml')
        return pattern

    def test_a_yaml_transformer_with_pattern_becomes_a_pattern_block(self):
        pattern = self.patterned(self.PATTERN)

        pipeline = export.capture(self.repo_path, [self.pipeline.uuid]).manifest['pipelines'][0]

        [entry] = [b for b in pipeline['blocks'] if b['uuid'] == pattern.uuid]
        self.assertEqual(entry['language'], 'pattern')
        self.assertEqual(entry['upstream'], [])
        self.assertEqual(entry['pattern'], dict(
            key='card_id',
            within_ms=600000,
            steps=[
                dict(name='small', when=[dict(field='amount', op='lt', value=1)], times=1,
                     absent=False),
                dict(name='large', when=[
                    dict(field='amount', op='gt', value=500),
                    dict(field='amount', op='le', value=10000),
                    dict(field='currency', op='eq', value='EUR'),
                ], times=1, absent=False,
                    without=[dict(field='type', op='eq', value='dispute')]),
                dict(name='refunded', when=[dict(field='type', op='eq', value='refund')],
                     times=1, absent=True),
            ],
            without=[dict(field='type', op='in', value=['card_reset', 'card_blocked'])],
        ))

    def test_a_step_with_more_goes_to_the_engine(self):
        pattern = self.patterned(self.PATTERN.replace(
            '- name: small\n', '- name: small\n              times: 2\n              more: true\n'))

        pipeline = export.capture(self.repo_path, [self.pipeline.uuid]).manifest['pipelines'][0]

        [entry] = [b for b in pipeline['blocks'] if b['uuid'] == pattern.uuid]
        self.assertEqual(entry['pattern']['steps'][0]['times'], 2)
        self.assertIs(entry['pattern']['steps'][0]['more'], True)
        self.assertNotIn('more', entry['pattern']['steps'][1])

    def test_measures_take_the_place_of_the_steps_events(self):
        pattern = self.patterned('''
            pattern:
              key: card_id
              key_as: card
              within_seconds: 60
              steps:
                - {name: small, times: 2}
                - {name: large}
              measures:
                first_small: {first: small.amount}
                smalls: {count: small}
                shop: {last: large.shop.id}
                started: pattern_start
        ''')

        pipeline = export.capture(self.repo_path, [self.pipeline.uuid]).manifest['pipelines'][0]

        [entry] = [b for b in pipeline['blocks'] if b['uuid'] == pattern.uuid]
        self.assertEqual(entry['pattern']['measures'], [
            dict(name='first_small', how='first', step='small', field='amount'),
            dict(name='smalls', how='count', step='small'),
            dict(name='shop', how='last', step='large', field='shop.id'),
            dict(name='started', how='start'),
        ])

    def test_an_export_with_a_pattern_is_written(self):
        pattern = self.patterned(self.PATTERN)
        out = Path(self.repo_path, 'exported_pattern')

        export.write(export.capture(self.repo_path, [self.pipeline.uuid]), str(out), force=True)

        self.assertRegex((out / 'report.txt').read_text(),
                         rf'pattern +transformer +{pattern.uuid}')

    def test_the_engine_accepts_the_exported_pattern(self):
        if not SERVICE_BINARY.is_file():
            self.skipTest('needs the mage-service binary (cargo build)')
        self.patterned(self.PATTERN)
        out = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, out, True)
        export.write(export.capture(self.repo_path, [self.pipeline.uuid]), str(out), force=True)

        result = subprocess.run(
            [str(SERVICE_BINARY), 'validate'], capture_output=True, text=True, timeout=60,
            env=dict(os.environ, MAGE_SERVICE_DIR=str(out)),
        )
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

        # A spec the engine refuses fails the validation (and so the image build).
        manifest = json.loads((out / 'service.json').read_text())
        [block] = [b for b in manifest['pipelines'][0]['blocks'] if b['language'] == 'pattern']
        block['pattern']['within_ms'] = 0
        (out / 'service.json').write_text(json.dumps(manifest))
        result = subprocess.run(
            [str(SERVICE_BINARY), 'validate'], capture_output=True, text=True, timeout=60,
            env=dict(os.environ, MAGE_SERVICE_DIR=str(out)),
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("a pattern's within is above 0", result.stdout + result.stderr)

    def test_a_pattern_says_what_to_fix(self):
        self.patterned('''
            pattern:
              within_seconds: 0
              steps: []
        ''')
        self.assertIn('pattern within_seconds is a number of seconds above 0', self.problems())

    def test_each_pattern_mistake_is_named(self):
        cases = {
            'steps: [{name: a, absent: true}, {name: b}]': 'only the last step can be',
            'steps: [{name: a}, {name: a}]': 'two steps are named a',
            'steps: [{name: pattern_end}]': 'pattern_end is a field of every pattern result',
            'steps: [{name: a, times: -1}, {name: b}]': 'step a times is a whole number',
            'steps: [{name: a}, {name: b, times: 0}]': 'an optional step or one that takes more',
            'steps: [{name: a, times: 3, at_most: 2}, {name: b}]': 'at_most is a whole number',
            'steps: [{name: a}, {name: b, at_most: 2}]': 'would never end a match',
            'steps: [{name: a, more: yes please}, {name: b}]': 'step a more is true or false',
            'steps: [{name: a}, {name: b, more: true}]': 'would never end a match',
            'steps: [{name: a}, {name: b, absent: true, more: true}]':
                'would never end a match',
            'steps: [{name: a, where: {n: {between: [1, 2]}}}]': 'not between',
            'steps: [{name: a, where: {n: {in: 3}}}]': 'in on n takes a list of values',
            'steps: [{name: a, where: {n: {gt: [1]}}}]': 'gt on n takes a number or a text',
            'steps: [{name: a, absent: true}]': 'absent step a follows another step',
            'steps: [{name: a}]\n  then: b': 'not then',
            'steps: [{name: a}, {name: b, without: {n: 1}}]': 'its without has no step after',
            'steps: [{name: a, without: {n: {in: 1}}}, {name: b}]': 'step a without',
            'steps: [{name: a}]\n  measures: {n: {median: a.x}}': 'measure n is pattern_start',
            'steps: [{name: a}]\n  measures: {n: {last: b.x}}': 'b is not a step',
            'steps: [{name: a}]\n  measures: {n: {last: a}}': 'names a field of a',
            'steps: [{name: a}, {name: b, absent: true}]\n  measures: {n: {count: b}}':
                'which is absent',
            'steps: [{name: a}]\n  measures: {key: {count: a}}': "the key's field",
            'steps: [{name: a}]\n  measures: []': 'pattern measures maps',
        }
        for steps, expected in cases.items():
            with self.subTest(steps=steps):
                self.pipeline.delete()
                self.pipeline = Pipeline.create(
                    f'{self._testMethodName}_stream', pipeline_type=PipelineType.STREAMING,
                    repo_path=self.repo_path,
                )
                self.patterned(f'pattern:\n  within_seconds: 60\n  {steps}\n')
                self.assertIn(expected, self.problems())


class RabbitmqExportTest(StreamExportTestCase):
    SOURCE = '''
        connector_type: rabbitmq
        connection_host: rabbit
        connection_port: 5672
        queue_name: orders
        username: svc
        password: "{{ env_var('RABBIT_PASSWORD') }}"
        batch_size: 50
        batch_timeout: 0.5
    '''
    SINK = '''
        connector_type: rabbitmq
        connection_host: rabbit
        connection_port: 5672
        queue_name: orders_clean
        password: "{{ env_var('RABBIT_PASSWORD') }}"
    '''

    def test_rabbitmq_source_and_sink_export_with_their_engine_feature(self):
        self.stream(source=self.SOURCE, sink=self.SINK)
        out = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, out, True)

        captured = export.capture(self.repo_path, [self.pipeline.uuid])
        export.write(captured, str(out), force=True)

        stream = captured.manifest['pipelines'][0]['stream']
        self.assertEqual(stream['source']['kind'], 'rabbitmq')
        self.assertEqual(stream['source']['config']['queue_name'], 'orders')
        self.assertEqual(stream['batch'], dict(max_records=50, max_wait_ms=500))
        self.assertEqual(stream['sinks'][0]['kind'], 'rabbitmq')
        self.assertEqual(captured.engine_features, ['rabbitmq'])
        self.assertIn('--features mage-service/rabbitmq', (out / 'Dockerfile').read_text())
        password = next(v for v in captured.manifest['environment']
                        if v['name'] == 'RABBIT_PASSWORD')
        self.assertTrue(password['secret'])
        self.assertEqual(password['used_by'], [])

    def test_a_transformer_that_settles_messages_itself_stays_on_python(self):
        """MageML's RabbitMQ source hands transformers the channel to ack, nack or reject;
        the engine acknowledges after its sinks, so such a stream is refused with the reason
        (and runs on the Python executor in MAGE_STREAM_RUNTIME auto)."""
        self.stream(source=self.SOURCE, sink=self.SINK, transformer=textwrap.dedent("""
            @transformer
            def clean(messages, *args, **kwargs):
                channel = kwargs['channel']
                for message in messages:
                    if not message.body:
                        channel.basic_reject(message.method.delivery_tag, requeue=False)
                return messages
        """))
        self.assertIn("acknowledges or rejects RabbitMQ messages itself with "
                      "kwargs['channel']", self.problems())

    def test_a_channel_column_is_not_a_channel(self):
        self.stream(source=self.SOURCE, sink=self.SINK, transformer=textwrap.dedent("""
            @transformer
            def clean(messages, *args, **kwargs):
                return [m for m in messages if m.get('channel') != 'test']
        """))
        export.capture(self.repo_path, [self.pipeline.uuid])

    def test_auto_ack_and_written_passwords_are_refused(self):
        self.stream(source=textwrap.dedent(self.SOURCE).replace(
            "\"{{ env_var('RABBIT_PASSWORD') }}\"", 'hunter2',  # pragma: allowlist secret
        ) + 'consume_config:\n  auto_ack: true\n')
        problems = self.problems()
        self.assertIn('password is written in the file', problems)
        self.assertIn('auto_ack', problems)


class IbmMqExportTest(StreamExportTestCase):
    SOURCE = '''
        connector_type: ibm_mq
        queue_manager: QM1
        channel: APP.SVRCONN
        connection_name: "mq1.example.com(1414),mq2.example.com(1414)"
        queue: ORDERS.IN
        user: app
        password: "{{ env_var('MQ_PASSWORD') }}"
        connections: 2
        batch_size: 100
        batch_timeout: 0.25
    '''
    SINK = '''
        connector_type: ibm_mq
        queue_manager: QM1
        channel: APP.SVRCONN
        host: mq1.example.com
        queue: ORDERS.CLEAN
        user: app
        password: "{{ env_var('MQ_PASSWORD') }}"
        cipher_spec: ANY_TLS13_OR_HIGHER
        key_repository: /etc/mq/keys/client
    '''

    def test_ibm_mq_exports_with_its_feature_and_the_pinned_client_in_the_image(self):
        self.stream(source=self.SOURCE, sink=self.SINK)
        out = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, out, True)

        captured = export.capture(self.repo_path, [self.pipeline.uuid])
        export.write(captured, str(out), force=True)

        stream = captured.manifest['pipelines'][0]['stream']
        self.assertEqual(stream['source']['kind'], 'ibm_mq')
        self.assertEqual(stream['source']['config']['connections'], 2)
        self.assertEqual(stream['source']['config']['queue'], 'ORDERS.IN')
        self.assertEqual(stream['batch'], dict(max_records=100, max_wait_ms=250))
        self.assertEqual(stream['sinks'][0]['config']['cipher_spec'], 'ANY_TLS13_OR_HIGHER')
        self.assertEqual(captured.engine_features, ['ibm-mq'])
        dockerfile = (out / 'Dockerfile').read_text()
        self.assertIn('--features mage-service/ibm-mq', dockerfile)
        self.assertIn(f'{export.IBM_MQ_CLIENT_SHA256}  /tmp/mq.tar.gz" | sha256sum -c -',
                      dockerfile)
        self.assertIn('build with --platform linux/amd64', dockerfile)
        # IBM's server refuses connections now and then; a build tries again.
        self.assertIn('curl -fsSL --retry 5 --retry-all-errors', dockerfile)
        self.assertIn('COPY --from=ibm-mq /opt/mqm /opt/mqm', dockerfile)
        self.assertIn('MAGE_SERVICE_MQ_LIBRARY=/opt/mqm/lib64/libmqm_r.so', dockerfile)
        self.assertIn('MQ_OVERRIDE_DATA_PATH=/tmp/mage-mq', dockerfile)
        self.assertIn("-name en_US -exec rm -rf {} +", dockerfile)
        password = next(v for v in captured.manifest['environment']
                        if v['name'] == 'MQ_PASSWORD')
        self.assertTrue(password['secret'])

    def test_streams_without_ibm_mq_carry_no_mq_client(self):
        self.stream(source=SOURCE, sink=SINK)
        out = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, out, True)
        captured = export.capture(self.repo_path, [self.pipeline.uuid])
        export.write(captured, str(out), force=True)
        self.assertNotIn('/opt/mqm', (out / 'Dockerfile').read_text())

    def test_missing_and_unsafe_settings_are_refused(self):
        source = textwrap.dedent(self.SOURCE).replace('channel: APP.SVRCONN\n', '').replace(
            "\"{{ env_var('MQ_PASSWORD') }}\"", 'hunter2',  # pragma: allowlist secret
        ) + 'cipher_spec: ANY_TLS13\nreconnect: true\n'
        self.stream(source=source)
        problems = self.problems()
        self.assertIn('IBM MQ settings need channel', problems)
        self.assertIn('password is written in the file', problems)
        self.assertIn('IBM MQ TLS needs both cipher_spec and key_repository', problems)
        self.assertIn('unknown IBM MQ settings reconnect', problems)


class ObjectStorageExportTest(StreamExportTestCase):
    def test_mage_s3_sinks_export_with_their_buffers_as_batches(self):
        self.stream(sink='''
            connector_type: amazon_s3
            bucket: lake
            prefix: /orders/raw/
            file_type: parquet
            buffer_size_mb: 16
            buffer_timeout_seconds: 60
            date_partition_format: "%Y/%m/%d"
        ''')
        captured = export.capture(self.repo_path, [self.pipeline.uuid])
        stream = captured.manifest['pipelines'][0]['stream']
        self.assertEqual(stream['sinks'][0]['kind'], 'object_storage')
        self.assertEqual(stream['sinks'][0]['config'], dict(
            url='s3://lake/orders/raw', format='parquet', date_partition_format='%Y/%m/%d',
        ))
        self.assertEqual(stream['batch']['max_bytes'], 16 * 1024 * 1024)
        self.assertEqual(stream['batch']['max_wait_ms'], 60_000)
        self.assertIn('object-store', captured.engine_features)
        self.assertTrue(any('each batch becomes one object' in n for n in captured.notes))

    def test_the_generic_sink_takes_any_store(self):
        self.stream(sink='''
            connector_type: object_storage
            url: "abfs://lake@shop.dfs.core.windows.net/orders"
            format: jsonl
        ''')
        captured = export.capture(self.repo_path, [self.pipeline.uuid])
        stream = captured.manifest['pipelines'][0]['stream']
        self.assertEqual(stream['sinks'][0]['config']['format'], 'jsonl')
        self.assertNotIn('max_bytes', stream['batch'])

    def test_what_would_change_values_or_needs_local_files_is_refused(self):
        self.stream(sink='''
            connector_type: google_cloud_storage
            bucket: lake
            prefix: raw
            file_type: csv
            path_to_credentials_json_file: ./google_credentials.json
        ''')
        problems = self.problems()
        self.assertIn('CSV has no types', problems)
        self.assertIn('GOOGLE_APPLICATION_CREDENTIALS', problems)


class PostgresSinkExportTest(StreamExportTestCase):
    def test_mage_postgres_sinks_export_to_the_engines_sink(self):
        self.stream(sink='''
            connector_type: postgres
            host: db.example.com
            database: shop
            username: stream
            password: "{{ env_var('PG_PASSWORD') }}"
            schema: raw
            table: orders
            unique_constraints: [order_id]
            unique_conflict_method: UPDATE
            sslmode: verify-full
        ''')
        captured = export.capture(self.repo_path, [self.pipeline.uuid])
        sink = captured.manifest['pipelines'][0]['stream']['sinks'][0]
        self.assertEqual(sink['kind'], 'postgres')
        self.assertEqual(sink['config']['unique_constraints'], ['order_id'])
        self.assertEqual(sink['config']['password'], {'$parts': [{'env': 'PG_PASSWORD'}]})
        self.assertIn('postgres', captured.engine_features)

    def test_a_written_password_and_an_unknown_method_are_refused(self):
        self.stream(sink='''
            connector_type: postgres
            host: db
            database: shop
            username: stream
            password: hunter2
            table: orders
            unique_conflict_method: MERGE
        ''')  # pragma: allowlist secret
        problems = self.problems()
        self.assertIn('password is written in the file', problems)
        self.assertIn('unique_conflict_method is IGNORE or UPDATE', problems)


class PostgresSourceExportTest(StreamExportTestCase):
    def test_change_capture_sources_export_to_the_engines_source(self):
        self.stream(source=textwrap.dedent('''
            connector_type: postgres
            host: db.example.com
            database: shop
            user: replicator
            password: "{{ env_var('PG_PASSWORD') }}"
            replication_slot: orders_slot
            publication_name: orders_pub
            tables: [public.orders]
            batch_size: 500
            batch_timeout: 2
            start_lsn: 0/16B3748
        '''))
        captured = export.capture(self.repo_path, [self.pipeline.uuid])
        stream = captured.manifest['pipelines'][0]['stream']
        source = stream['source']
        self.assertEqual(source['kind'], 'postgres')
        self.assertEqual(source['config']['replication_slot'], 'orders_slot')
        self.assertEqual(source['config']['tables'], ['public.orders'])
        self.assertEqual(source['config']['password'], {'$parts': [{'env': 'PG_PASSWORD'}]})
        self.assertNotIn('batch_size', source['config'])
        self.assertEqual(stream['batch']['max_records'], 500)
        self.assertEqual(stream['batch']['max_wait_ms'], 2000)
        self.assertIn('postgres', captured.engine_features)

    def test_a_written_password_and_a_bad_start_position_are_refused(self):
        self.stream(source=textwrap.dedent('''
            connector_type: postgres
            host: db
            database: shop
            password: hunter2
            start_lsn: yesterday
            slot: x
        '''))  # pragma: allowlist secret
        problems = self.problems()
        self.assertIn('password is written in the file', problems)
        self.assertIn('start_lsn yesterday is not a log position', problems)
        self.assertIn('PostgreSQL source settings need user', problems)
        self.assertIn('unknown PostgreSQL source settings slot', problems)


class MySqlSourceExportTest(StreamExportTestCase):
    def test_mysql_change_capture_exports_to_the_engines_source(self):
        self.stream(source=textwrap.dedent('''
            connector_type: mysql
            host: db.example.com
            database: shop
            user: replicator
            password: "{{ env_var('MYSQL_PASSWORD') }}"
            tables: [orders, audit.events]
            snapshot: initial
            server_id: 4242
            batch_size: 500
            batch_timeout: 2
        '''))
        captured = export.capture(self.repo_path, [self.pipeline.uuid])
        stream = captured.manifest['pipelines'][0]['stream']
        source = stream['source']
        self.assertEqual(source['kind'], 'mysql')
        self.assertEqual(source['config']['tables'], ['orders', 'audit.events'])
        self.assertEqual(source['config']['password'], {'$parts': [{'env': 'MYSQL_PASSWORD'}]})
        self.assertEqual(source['config']['server_id'], 4242)
        self.assertNotIn('batch_size', source['config'])
        self.assertEqual(stream['batch']['max_records'], 500)
        self.assertIn('mysql', captured.engine_features)

    def test_mysql_settings_say_what_to_fix(self):
        self.stream(source=textwrap.dedent('''
            connector_type: mysql
            host: db
            database: shop
            password: hunter2
            snapshot: always
            server_id: 0
            slot: x
        '''))  # pragma: allowlist secret
        problems = self.problems()
        self.assertIn('password is written in the file', problems)
        self.assertIn('MySQL snapshot is initial or never', problems)
        self.assertIn('server_id is a replica id', problems)
        self.assertIn('MySQL source settings need user', problems)
        self.assertIn('unknown MySQL source settings slot', problems)


class MySqlSinkExportTest(StreamExportTestCase):
    def io_config(self):
        (Path(self.repo_path) / 'io_config.yaml').write_text(textwrap.dedent('''
            warehouse:
              MYSQL_HOST: db.example.com
              MYSQL_PORT: 3307
              MYSQL_USER: writer
              MYSQL_PASSWORD: "{{ env_var('MYSQL_PASSWORD') }}"
              MYSQL_DATABASE: shop
        '''))

    def test_the_mysql_sink_exports_its_profile_and_table(self):
        self.io_config()
        self.stream(sink=textwrap.dedent('''
            connector_type: mysql
            profile: warehouse
            config:
              table_name: orders
              schema_name: analytics
              unique_constraints: [order_id]
              unique_conflict_method: UPDATE
        '''))
        captured = export.capture(self.repo_path, [self.pipeline.uuid])
        [sink] = captured.manifest['pipelines'][0]['stream']['sinks']
        self.assertEqual(sink['kind'], 'mysql')
        config = sink['config']
        self.assertEqual(config['host'], 'db.example.com')
        self.assertEqual(config['user'], 'writer')
        self.assertEqual(config['password'], {'$parts': [{'env': 'MYSQL_PASSWORD'}]})
        self.assertEqual(config['database'], 'analytics')
        self.assertEqual(config['table'], 'orders')
        self.assertEqual(config['unique_constraints'], ['order_id'])
        self.assertIn('mysql', captured.engine_features)

    def test_mysql_sink_settings_say_what_to_fix(self):
        self.io_config()
        self.stream(sink=textwrap.dedent('''
            connector_type: mysql
            profile: warehouse
            table: wrong_place
            config:
              if_exists: replace
              unique_conflict_method: IGNORE
              index: true
        '''))
        problems = self.problems()
        self.assertIn('unknown MySQL sink settings table', problems)
        self.assertIn('services do not take these MySQL export settings: index', problems)
        self.assertIn('if_exists is append', problems)
        self.assertIn('unique_conflict_method is UPDATE, not IGNORE', problems)
        self.assertIn('the MySQL sink needs config.table_name', problems)


class MsSqlSinkExportTest(StreamExportTestCase):
    def io_config(self, driver='pymssql'):
        (Path(self.repo_path) / 'io_config.yaml').write_text(textwrap.dedent(f'''
            warehouse:
              MSSQL_HOST: db.example.com
              MSSQL_PORT: 1433
              MSSQL_USER: writer
              MSSQL_PASSWORD: "{{{{ env_var('MSSQL_PASSWORD') }}}}"
              MSSQL_DATABASE: shop
              MSSQL_SCHEMA: dbo
              MSSQL_DRIVER: {driver}
        '''))

    def test_the_sql_server_sink_exports_its_profile_and_table(self):
        self.io_config()
        self.stream(sink=textwrap.dedent('''
            connector_type: mssql
            profile: warehouse
            config:
              table_name: orders
              schema_name: analytics
              unique_constraints: [order_id]
              unique_conflict_method: UPDATE
        '''))
        captured = export.capture(self.repo_path, [self.pipeline.uuid])
        [sink] = captured.manifest['pipelines'][0]['stream']['sinks']
        self.assertEqual(sink['kind'], 'mssql')
        config = sink['config']
        self.assertEqual(config['host'], 'db.example.com')
        self.assertEqual(config['username'], 'writer')
        self.assertEqual(config['password'], {'$parts': [{'env': 'MSSQL_PASSWORD'}]})
        self.assertEqual(config['schema'], 'analytics')
        self.assertEqual(config['table'], 'orders')
        # FreeTDS encrypts when the server offers TLS; the engine does the same.
        self.assertEqual(config['encrypt'], 'optional')
        self.assertEqual(config['unique_constraints'], ['order_id'])
        self.assertIn('mssql', captured.engine_features)

    def test_an_odbc_profile_always_encrypts(self):
        self.io_config(driver='"ODBC Driver 18 for SQL Server"')
        self.stream(sink=textwrap.dedent('''
            connector_type: mssql
            profile: warehouse
            config:
              table_name: orders
        '''))
        captured = export.capture(self.repo_path, [self.pipeline.uuid])
        [sink] = captured.manifest['pipelines'][0]['stream']['sinks']
        self.assertIs(sink['config']['encrypt'], True)
        self.assertEqual(sink['config']['schema'], 'dbo')

    def test_sql_server_sink_settings_say_what_to_fix(self):
        self.io_config()
        self.stream(sink=textwrap.dedent('''
            connector_type: mssql
            profile: warehouse
            table: wrong_place
            config:
              if_exists: replace
              unique_conflict_method: MERGE
              index: true
        '''))
        problems = self.problems()
        self.assertIn('unknown SQL Server sink settings table', problems)
        self.assertIn('services do not take these SQL Server export settings: index', problems)
        self.assertIn('if_exists is append', problems)
        self.assertIn('unique_conflict_method is UPDATE or IGNORE, not MERGE', problems)
        self.assertIn('unique_conflict_method needs unique_constraints', problems)
        self.assertIn('the SQL Server sink needs config.table_name', problems)


class AzureDataLakeExportTest(StreamExportTestCase):
    def test_the_azure_data_lake_sink_is_the_engines_delta_sink(self):
        self.stream(sink=textwrap.dedent('''
            connector_type: azure_data_lake
            table_uri: abfss://lake@account.dfs.core.windows.net/events
            account_name: account
            access_key: "{{ env_var('AZURE_KEY') }}"
            mode: append
            timestamp_unit: ms
        '''))
        captured = export.capture(self.repo_path, [self.pipeline.uuid])
        [sink] = captured.manifest['pipelines'][0]['stream']['sinks']
        self.assertEqual(sink['kind'], 'delta')
        self.assertEqual(sink['config']['table'],
                         'abfss://lake@account.dfs.core.windows.net/events')
        self.assertEqual(sink['config']['storage_options'], dict(
            azure_storage_account_name='account',
            azure_storage_access_key={'$parts': [{'env': 'AZURE_KEY'}]},
        ))
        self.assertTrue(sink['config']['create_table'])
        self.assertEqual(sink['config']['timestamp_unit'], 'ms')
        self.assertIn('delta', captured.engine_features)

    def test_azure_data_lake_settings_say_what_to_fix(self):
        self.stream(sink=textwrap.dedent('''
            connector_type: azure_data_lake
            account_name: account
            access_key: plain-key
            mode: overwrite
            file_type: parquet
            timestamp_unit: minutes
        '''))  # pragma: allowlist secret
        problems = self.problems()
        self.assertIn('access_key is written in the file', problems)
        self.assertIn('mode is append', problems)
        self.assertIn('timestamp_unit is s, ms, us or ns', problems)
        self.assertIn('the sink writes Delta', problems)
        self.assertIn('the Azure Data Lake sink needs table_uri', problems)


class KinesisSinkExportTest(StreamExportTestCase):
    def test_the_kinesis_sink_exports_to_the_engines_sink(self):
        self.stream(sink=textwrap.dedent('''
            connector_type: kinesis
            stream_name: orders
            partition_key: shop
        '''))
        captured = export.capture(self.repo_path, [self.pipeline.uuid])
        [sink] = captured.manifest['pipelines'][0]['stream']['sinks']
        self.assertEqual(sink['kind'], 'kinesis')
        self.assertEqual(sink['config'], dict(stream_name='orders', partition_key='shop'))
        self.assertIn('kinesis', captured.engine_features)

    def test_kinesis_sink_settings_say_what_to_fix(self):
        self.stream(sink=textwrap.dedent('''
            connector_type: kinesis
            stream_name: orders
            shards: 2
        '''))
        problems = self.problems()
        self.assertIn('unknown Kinesis sink settings shards', problems)
        self.assertIn('the Kinesis sink needs partition_key', problems)


class KinesisSourceExportTest(StreamExportTestCase):
    def test_the_kinesis_source_exports_to_the_engines_source(self):
        self.stream(source=textwrap.dedent('''
            connector_type: kinesis
            stream_name: orders
            batch_size: 500
        '''))
        captured = export.capture(self.repo_path, [self.pipeline.uuid])
        source = captured.manifest['pipelines'][0]['stream']['source']
        self.assertEqual(source['kind'], 'kinesis')
        self.assertEqual(source['config'], dict(stream_name='orders', batch_size=500))
        self.assertIn('kinesis', captured.engine_features)

    def test_kinesis_source_settings_say_what_to_fix(self):
        self.stream(source='connector_type: kinesis\nshard: x\n')
        problems = self.problems()
        self.assertIn('unknown Kinesis source settings shard', problems)
        self.assertIn('the Kinesis source needs stream_name', problems)


class InfluxDbSourceExportTest(StreamExportTestCase):
    def test_the_influxdb_source_exports_to_the_engines_source(self):
        self.stream(source=textwrap.dedent('''
            connector_type: influxdb
            url: http://influx:8086
            token: "{{ env_var('INFLUX_TOKEN') }}"
            org: mage
            bucket: metrics
            filter_fn: r._measurement == "cpu"
            time_delay: 1m
            timeout_ms: 2000
            batch_size: 500
            measurement: ignored
        '''))
        captured = export.capture(self.repo_path, [self.pipeline.uuid])
        stream = captured.manifest['pipelines'][0]['stream']
        source = stream['source']
        self.assertEqual(source['kind'], 'influxdb')
        self.assertEqual(source['config']['token'], {'$parts': [{'env': 'INFLUX_TOKEN'}]})
        self.assertEqual(source['config']['time_delay'], '1m')
        self.assertNotIn('measurement', source['config'])
        self.assertEqual(stream['batch']['max_records'], 500)

    def test_influxdb_source_settings_say_what_to_fix(self):
        self.stream(source='connector_type: influxdb\nurl: http://influx:8086\n'
                           'token: plain\nquery: x\n')  # pragma: allowlist secret
        problems = self.problems()
        self.assertIn('token is written in the file', problems)
        self.assertIn('InfluxDB source settings need org', problems)
        self.assertIn('unknown InfluxDB source settings query', problems)


class PythonSinkExportTest(StreamExportTestCase):
    def test_a_warehouse_sink_runs_as_mageml_s_sink_with_its_profile_inline(self):
        (Path(self.repo_path) / 'io_config.yaml').write_text(textwrap.dedent('''
            other:
              POSTGRES_PASSWORD: never-copied
            lake:
              DUCKDB_DATABASE: /data/lake.duckdb
              SNOWFLAKE_PASSWORD: "{{ env_var('SF_PASSWORD') }}"
              GOOGLE_SERVICE_ACC_KEY_FILEPATH: /secrets/key.json
        '''))  # pragma: allowlist secret
        self.stream(sink=textwrap.dedent('''
            connector_type: duckdb
            profile: lake
            config:
              table_name: events
        '''))
        captured = export.capture(self.repo_path, [self.pipeline.uuid])
        [sink] = captured.manifest['pipelines'][0]['stream']['sinks']
        self.assertEqual(sink['kind'], 'python')
        settings = sink['config']['sink']
        self.assertEqual(settings['connector_type'], 'duckdb')
        self.assertEqual(settings['config'], dict(table_name='events'))
        self.assertEqual(settings['io_config']['DUCKDB_DATABASE'], '/data/lake.duckdb')
        self.assertEqual(settings['io_config']['SNOWFLAKE_PASSWORD'],
                         {'$parts': [{'env': 'SF_PASSWORD'}]})
        # Only the profile the sink names goes into the manifest.
        self.assertNotIn('never-copied', json.dumps(captured.manifest))

    def test_a_secret_written_in_the_profile_stops_the_export(self):
        (Path(self.repo_path) / 'io_config.yaml').write_text(
            'lake:\n  SNOWFLAKE_PASSWORD: hunter2\n')  # pragma: allowlist secret
        self.stream(sink='connector_type: snowflake\nprofile: lake\nconfig:\n  table_name: t\n')
        self.assertIn('profile lake writes SNOWFLAKE_PASSWORD in io_config.yaml', self.problems())

    def test_a_sink_written_in_python_runs_its_code_in_the_worker(self):
        self.add('source', 'data_loader', SOURCE, language='yaml')
        source = self.pipeline.get_block(f'{self.pipeline.uuid}_source')
        block = self.add('custom', 'data_exporter', textwrap.dedent('''
            from mage_ai.streaming.sinks.base_python import BasePythonSink

            @streaming_sink
            class Sink(BasePythonSink):
                def batch_write(self, messages):
                    pass
        '''), upstream=[source], language='python')
        captured = export.capture(self.repo_path, [self.pipeline.uuid])
        [sink] = captured.manifest['pipelines'][0]['stream']['sinks']
        self.assertEqual(sink['kind'], 'python')
        self.assertEqual(sink['config']['block'], block.uuid)
        self.assertTrue(sink['config']['file'].endswith(f'{block.uuid}.py'))
        self.assertIn(Path(block.file_path).resolve(), captured.files)


class FileSourceExportTest(StreamExportTestCase):
    def test_a_file_source_exports_to_the_engines_source(self):
        self.stream(source=textwrap.dedent('''
            connector_type: object_storage
            url: s3://landing/orders
            pattern: "2026/*/*.csv"
            format: csv
            delimiter: ";"
            poll_seconds: 30
            settle_seconds: "10"
            file_column: _file
        '''))
        captured = export.capture(self.repo_path, [self.pipeline.uuid])
        source = captured.manifest['pipelines'][0]['stream']['source']
        self.assertEqual(source['kind'], 'object_storage')
        self.assertEqual(source['config'], {
            'url': 's3://landing/orders', 'pattern': '2026/*/*.csv', 'format': 'csv',
            'delimiter': ';', 'poll_seconds': 30.0, 'settle_seconds': 10.0,
            'file_column': '_file',
        })
        self.assertIn('object-store', captured.engine_features)

    def test_file_source_settings_say_what_to_fix(self):
        self.stream(source=textwrap.dedent('''
            connector_type: object_storage
            format: xml
            start: now
            poll_seconds: soon
            delimiter: "::"
            bucket: x
        '''))
        problems = self.problems()
        self.assertIn('the file source needs url', problems)
        self.assertIn('format xml is not read', problems)
        self.assertIn('start is earliest', problems)
        self.assertIn('poll_seconds is a number of seconds', problems)
        self.assertIn('delimiter is one character', problems)
        self.assertIn('unknown file source settings bucket', problems)

    def test_files_write_exactly_once_into_tables_and_not_into_kafka(self):
        self.stream(source=textwrap.dedent('''
            connector_type: object_storage
            url: file:///data/landing
            delivery: exactly_once
        '''))
        problems = self.problems()
        self.assertIn('exactly_once from files writes into PostgreSQL, Iceberg or Delta',
                      problems)

    def test_files_into_postgres_export_exactly_once(self):
        self.stream(source=textwrap.dedent('''
            connector_type: object_storage
            url: file:///data/landing
            delivery: exactly_once
        '''), sink=ExactlyOnceExportTest.POSTGRES)
        captured = export.capture(self.repo_path, [self.pipeline.uuid])
        stream = captured.manifest['pipelines'][0]['stream']
        self.assertEqual(stream['delivery'], 'exactly_once')
        self.assertNotIn('delivery', stream['source']['config'])


class SqsSourceExportTest(StreamExportTestCase):
    def test_sqs_sources_export_to_the_engines_source(self):
        self.stream(source=textwrap.dedent('''
            connector_type: amazon_sqs
            queue_name: orders
            batch_size: 50
            wait_time_seconds: 10
            message_deletion_method: AFTER_RECEIVED
            serde_config:
              serialization_method: RAW_VALUE
        '''))
        captured = export.capture(self.repo_path, [self.pipeline.uuid])
        stream = captured.manifest['pipelines'][0]['stream']
        self.assertEqual(stream['source']['kind'], 'sqs')
        self.assertEqual(stream['source']['config']['queue_name'], 'orders')
        self.assertNotIn('message_deletion_method', stream['source']['config'])
        self.assertEqual(stream['batch']['max_records'], 50)
        self.assertIn('sqs', captured.engine_features)

    def test_manual_deletion_and_other_formats_are_refused(self):
        self.stream(source=textwrap.dedent('''
            connector_type: amazon_sqs
            message_deletion_method: MANUAL
            serde_config:
              serialization_method: AVRO
        '''))
        problems = self.problems()
        self.assertIn('SQS settings need queue_name or queue_url', problems)
        self.assertIn('message_deletion_method MANUAL', problems)
        self.assertIn('SQS messages are JSON or RAW_VALUE, not AVRO', problems)


class PubSubExportTest(StreamExportTestCase):
    def test_pubsub_streams_export_to_the_engines_source_and_sink(self):
        self.stream(
            source=textwrap.dedent('''
                connector_type: google_cloud_pubsub
                project_id: shop
                topic_id: orders
                subscription_id: scorer
                batch_size: 200
                timeout: 5
            '''),
            sink=textwrap.dedent('''
                connector_type: google_cloud_pubsub
                project_id: shop
                topic_id: scores
            '''),
        )
        captured = export.capture(self.repo_path, [self.pipeline.uuid])
        stream = captured.manifest['pipelines'][0]['stream']
        self.assertEqual(stream['source']['kind'], 'pubsub')
        self.assertEqual(stream['source']['config'], dict(
            project_id='shop', topic_id='orders', subscription_id='scorer',
        ))
        self.assertEqual(stream['batch']['max_records'], 200)
        self.assertEqual(stream['sinks'][0]['kind'], 'pubsub')
        self.assertIn('pubsub', captured.engine_features)

    def test_a_credentials_file_is_refused(self):
        self.stream(sink=textwrap.dedent('''
            connector_type: google_cloud_pubsub
            project_id: shop
            path_to_credentials_json_file: ./google_credentials.json
        '''))
        problems = self.problems()
        self.assertIn('GOOGLE_APPLICATION_CREDENTIALS', problems)
        self.assertIn('Pub/Sub settings need topic_id', problems)


class ActiveMqExportTest(StreamExportTestCase):
    def test_activemq_streams_export_to_the_engines_source_and_sink(self):
        self.stream(
            source=textwrap.dedent('''
                connector_type: activemq
                connection_host: mq.example.com
                connection_port: 61613
                queue_name: orders
                username: reader
                password: "{{ env_var('MQ_PASSWORD') }}"
                batch_size: 100
                batch_timeout: 0.5
            '''),
            sink=textwrap.dedent('''
                connector_type: activemq
                connection_host: mq.example.com
                connection_port: 61613
                queue_name: scores
                receipt_timeout: 10
            '''),
        )
        captured = export.capture(self.repo_path, [self.pipeline.uuid])
        stream = captured.manifest['pipelines'][0]['stream']
        self.assertEqual(stream['source']['kind'], 'activemq')
        self.assertNotIn('batch_size', stream['source']['config'])
        self.assertEqual(stream['batch'], dict(max_records=100, max_wait_ms=500))
        self.assertEqual(stream['sinks'][0]['config']['receipt_timeout'], 10)
        self.assertIn('activemq', captured.engine_features)

    def test_a_written_password_is_refused(self):
        self.stream(sink=textwrap.dedent('''
            connector_type: activemq
            connection_host: mq
            connection_port: 61613
            queue_name: scores
            password: hunter2
        '''))  # pragma: allowlist secret
        self.assertIn('password is written in the file', self.problems())


class SearchSinkExportTest(StreamExportTestCase):
    def export_search(self, connector_type, auth):
        self.stream(sink=textwrap.dedent(f'''
            connector_type: {connector_type}
            host: https://search.example.com
            index_name: orders
            _id: order_id
            {auth}
        '''))
        captured = export.capture(self.repo_path, [self.pipeline.uuid])
        sink = captured.manifest['pipelines'][0]['stream']['sinks'][0]
        self.assertEqual(sink['kind'], 'search')
        self.assertEqual(sink['config']['engine'], connector_type)
        self.assertEqual(sink['config']['_id'], 'order_id')
        self.assertIn('search', captured.engine_features)

    def test_elasticsearch_sinks_export_to_the_search_sink(self):
        self.export_search('elasticsearch', "api_key: \"{{ env_var('ES_KEY') }}\"")

    def test_opensearch_sinks_export_to_the_search_sink(self):
        self.export_search('opensearch', 'http_auth: "@awsauth"')

    def test_written_secrets_and_local_files_are_refused(self):
        self.stream(sink=textwrap.dedent('''
            connector_type: opensearch
            host: https://search.example.com
            index_name: orders
            http_auth: admin:hunter2
            ca_cert: ./ca.pem
            _op_type: upsert
        '''))  # pragma: allowlist secret
        problems = self.problems()
        self.assertIn('http_auth holds a password written in the file', problems)
        self.assertIn('ca_cert names a file on this machine', problems)
        self.assertIn('_op_type is index, create or update', problems)


class InfluxDbSinkExportTest(StreamExportTestCase):
    def test_influxdb_sinks_export_to_the_influxdb_sink(self):
        """Exporting a stream with an InfluxDB sink stopped: the engine had none."""
        self.stream(sink=textwrap.dedent('''
            connector_type: influxdb
            url: https://influx.example.com
            token: "{{ env_var('INFLUX_TOKEN') }}"
            org: analytics
            bucket: events
            measurement: orders
            batch_size: 100
        '''))
        captured = export.capture(self.repo_path, [self.pipeline.uuid])
        sink = captured.manifest['pipelines'][0]['stream']['sinks'][0]
        self.assertEqual(sink['kind'], 'influxdb')
        self.assertEqual(sink['config']['bucket'], 'events')
        self.assertNotIn('batch_size', sink['config'])
        self.assertIn('influxdb', captured.engine_features)

    def test_a_written_token_is_refused(self):
        self.stream(sink=textwrap.dedent('''
            connector_type: influxdb
            url: https://influx.example.com
            token: plain-token-value
            org: analytics
        '''))  # pragma: allowlist secret
        self.assertIn('token is written in the file', self.problems())


class IcebergSinkExportTest(StreamExportTestCase):
    def test_iceberg_sinks_export_to_the_iceberg_sink_with_its_feature(self):
        self.stream(sink=textwrap.dedent('''
            connector_type: iceberg
            catalog:
              type: rest
              uri: https://catalog.example.com/api/catalog
              warehouse: lake
              credential: "{{ env_var('ICEBERG_CREDENTIAL') }}"
            table: analytics.orders
            create_table: true
            columns:
              ts: timestamptz
            partition_by: [day(ts)]
        '''))
        captured = export.capture(self.repo_path, [self.pipeline.uuid])
        sink = captured.manifest['pipelines'][0]['stream']['sinks'][0]
        self.assertEqual(sink['kind'], 'iceberg')
        self.assertEqual(sink['config']['table'], 'analytics.orders')
        self.assertEqual(sink['config']['partition_by'], ['day(ts)'])
        self.assertIn('iceberg', captured.engine_features)

    def test_written_credentials_and_catalogs_services_cannot_use_are_refused(self):
        self.stream(sink=textwrap.dedent('''
            connector_type: iceberg
            catalog:
              type: memory
              token: plain-token-value
              s3.secret-access-key: plain-secret
            table: orders
            partitions: 4
            partition_by: [bucket(16, id), week(ts)]
        '''))  # pragma: allowlist secret
        problems = self.problems()
        self.assertIn('unknown Iceberg settings partitions', problems)
        self.assertIn('catalog.uri', problems)
        self.assertIn('a memory catalog lives in one process', problems)
        self.assertIn('catalog.token is written in the file', problems)
        self.assertIn('catalog.s3.secret-access-key is written in the file', problems)
        self.assertIn('table with its namespace', problems)
        # bucket(16, id), split by YAML at its comma, reads whole; week is no transform.
        self.assertNotIn("'bucket(16'", problems)
        self.assertIn("partition_by 'week(ts)'", problems)


class ClickHouseSinkExportTest(StreamExportTestCase):
    def test_the_profile_and_table_become_the_engines_settings(self):
        (Path(self.repo_path) / 'io_config.yaml').write_text(textwrap.dedent('''
            version: 0.1.1
            warehouse:
              CLICKHOUSE_HOST: "{{ env_var('CH_HOST') }}"
              CLICKHOUSE_PORT: 8443
              CLICKHOUSE_INTERFACE: https
              CLICKHOUSE_USERNAME: stream
              CLICKHOUSE_PASSWORD: "{{ env_var('CH_PASSWORD') }}"
              CLICKHOUSE_DATABASE: analytics
        '''))
        self.stream(sink='''
            connector_type: clickhouse
            profile: warehouse
            config:
              table_name: events
        ''')
        captured = export.capture(self.repo_path, [self.pipeline.uuid])
        sink = captured.manifest['pipelines'][0]['stream']['sinks'][0]
        self.assertEqual(sink['kind'], 'clickhouse')
        self.assertEqual(sink['config']['table'], 'events')
        self.assertEqual(sink['config']['database'], 'analytics')
        self.assertTrue(sink['config']['secure'])
        self.assertEqual(sink['config']['host'], {'$parts': [{'env': 'CH_HOST'}]})
        password = next(v for v in captured.manifest['environment']
                        if v['name'] == 'CH_PASSWORD')
        self.assertTrue(password['secret'])

    def test_a_mirror_exports_and_soft_deletes_are_refused(self):
        (Path(self.repo_path) / 'io_config.yaml').write_text(textwrap.dedent('''
            version: 0.1.1
            default:
              CLICKHOUSE_HOST: ch.example.com
        '''))
        self.stream(sink='''
            connector_type: clickhouse
            config:
              table_name: "copy_{_mage_table}"
            mirror:
              key: {orders: [id]}
        ''')
        captured = export.capture(self.repo_path, [self.pipeline.uuid])
        sink = captured.manifest['pipelines'][0]['stream']['sinks'][0]['config']
        self.assertEqual(sink['mirror'], {'key': {'orders': ['id']}})
        self.assertEqual(sink['table'], 'copy_{_mage_table}')
        sink_file = next(Path(self.repo_path, 'data_exporters').glob('*sink.yaml'))
        sink_file.write_text(sink_file.read_text() + '  deletes: soft\n')
        self.assertIn('a ClickHouse mirror takes deletes: delete', self.problems())

    def test_a_sink_may_name_its_connection_instead_of_a_profile(self):
        self.stream(sink='''
            connector_type: clickhouse
            host: ch.example.com
            port: 8443
            secure: true
            username: loader
            password: "{{ env_var('CH_PASSWORD') }}"
            database: analytics
            config:
              table_name: "{_mage_table}"
            mirror:
              key: [id]
        ''')
        captured = export.capture(self.repo_path, [self.pipeline.uuid])
        sink = captured.manifest['pipelines'][0]['stream']['sinks'][0]['config']
        self.assertEqual((sink['host'], sink['port'], sink['secure'], sink['database']),
                         ('ch.example.com', 8443, True, 'analytics'))
        self.assertEqual(sink['password'], {'$parts': [{'env': 'CH_PASSWORD'}]})
        self.assertEqual(sink['table'], '{_mage_table}')
        self.assertEqual(sink['mirror'], {'key': ['id']})

    def test_a_written_password_is_refused(self):
        self.stream(sink='''
            connector_type: clickhouse
            host: ch.example.com
            password: hunter2
            config: {table_name: events}
        ''')  # pragma: allowlist secret
        self.assertIn('password is written in the file', self.problems())

    def test_a_missing_table_or_profile_is_refused(self):
        self.stream(sink='connector_type: clickhouse\nprofile: nowhere\nconfig: {}\n')
        problems = self.problems()
        self.assertIn('needs config.table_name', problems)
        self.assertIn('no profile nowhere', problems)


class StreamRefusalTest(StreamExportTestCase):
    def test_unsupported_connectors_name_what_runs_now(self):
        self.stream(source='connector_type: carrier_pigeon\nloft: orders\n')
        problems = self.problems()
        self.assertIn(
            'uses the carrier_pigeon connector; services run activemq, amazon_sqs, amplitude, '
            'azure_event_hub, google_cloud_pubsub, ibm_mq, influxdb, kafka, kinesis, mongodb, '
            'mysql, nats, nats_js, object_storage, postgres, rabbitmq, webhook '
            'sources now',
            problems,
        )

    def test_a_source_written_in_python_runs_its_code_in_the_worker(self):
        block = self.stream(source='''
            from mage_ai.streaming.sources.base_python import BasePythonSource

            @streaming_source
            class Source(BasePythonSource):
                def batch_read(self, handler):
                    handler([{'a': 1}])
        ''', source_language='python')
        captured = export.capture(self.repo_path, [self.pipeline.uuid])
        source = captured.manifest['pipelines'][0]['stream']['source']
        self.assertEqual(source['kind'], 'python')
        self.assertEqual(source['config']['block'], block.uuid)
        self.assertIn(Path(block.file_path).resolve(), captured.files)
        self.assertTrue(captured.needs_python)

    def test_a_password_written_in_the_file_is_refused(self):
        self.stream(source=SOURCE.replace(
            "\"{{ env_var('KAFKA_PASSWORD') }}\"", 'hunter2',  # pragma: allowlist secret
        ))
        self.assertIn('sasl_config.password is written in the file', self.problems())

    def test_settings_services_cannot_honour_are_refused(self):
        self.stream(source=textwrap.dedent(SOURCE) + textwrap.dedent('''
            include_metadata: true
            serde_config:
              serialization_method: PROTOBUF
              schema_classpath: missing_schemas.orders_pb2.Order
            offset:
              type: beginning
            fetch_size: 10
        '''))
        problems = self.problems()
        self.assertIn('schema_classpath missing_schemas.orders_pb2.Order could not be imported',
                      problems)
        self.assertIn('offset needs partitions', problems)
        self.assertIn('unknown Kafka settings fetch_size', problems)

    def test_avro_messages_go_with_their_registry_and_its_password_as_a_reference(self):
        self.stream(source=textwrap.dedent(SOURCE) + textwrap.dedent('''
            serde_config:
              serialization_method: AVRO
              schema_registry_url: https://registry.example.com
              schema_registry_username: reader
              schema_registry_password: "{{ env_var('REGISTRY_PASSWORD') }}"
              schema_classpath: unused
        '''))
        captured = export.capture(self.repo_path, [self.pipeline.uuid])
        serde = captured.manifest['pipelines'][0]['stream']['source']['config']['serde_config']
        self.assertEqual(serde['serialization_method'], 'AVRO')
        self.assertEqual(serde['schema_registry_url'], 'https://registry.example.com')
        self.assertNotIn('schema_classpath', serde)
        self.assertIn('REGISTRY_PASSWORD', json.dumps(serde['schema_registry_password']))

    def test_azure_event_hubs_is_read_through_its_kafka_endpoint(self):
        self.stream(source=textwrap.dedent('''
            connector_type: azure_event_hub
            connection_str: "{{ env_var('EVENT_HUBS_CONNECTION') }}"
            eventhub_name: orders
        '''))
        captured = export.capture(self.repo_path, [self.pipeline.uuid])
        source = captured.manifest['pipelines'][0]['stream']['source']
        self.assertEqual(source['kind'], 'kafka')
        self.assertEqual(source['config']['topic'], 'orders')
        self.assertEqual(source['config']['consumer_group'], '$Default')
        self.assertIn('EVENT_HUBS_CONNECTION',
                      json.dumps(source['config']['event_hubs_connection_string']))

    def test_an_event_hubs_connection_string_written_in_the_file_is_refused(self):
        self.stream(source=textwrap.dedent('''
            connector_type: azure_event_hub
            connection_str: Endpoint=sb://x.servicebus.windows.net/;SharedAccessKey=k
        '''))  # pragma: allowlist secret
        problems = self.problems()
        self.assertIn('connection_str is written in the file', problems)
        self.assertIn('Azure Event Hubs needs eventhub_name', problems)

    def test_nats_jetstream_streams_keep_their_settings(self):
        """nats is the name Mage runs; the export refused it and took only nats_js."""
        self.stream(
            source=textwrap.dedent('''
                connector_type: nats
                server_url: nats://nats:4222
                stream_name: orders
                subject: orders.new
                consumer_name: scorer
                batch_size: 200
                timeout: 0.5
                ack_wait: 120
                user_credentials: [reader, "{{ env_var('NATS_PASSWORD') }}"]
            '''),
            sink=textwrap.dedent('''
                connector_type: nats_js
                server_url: nats://nats:4222
                subject: scores.new
            '''),
        )
        # nats_js stays an alias.
        captured = export.capture(self.repo_path, [self.pipeline.uuid])
        stream = captured.manifest['pipelines'][0]['stream']
        self.assertEqual(stream['source']['kind'], 'nats')
        self.assertEqual(stream['source']['config']['consumer_name'], 'scorer')
        self.assertEqual(stream['batch'], dict(stream['batch'], max_records=200, max_wait_ms=500))
        self.assertIn('NATS_PASSWORD', json.dumps(stream['source']['config']))
        self.assertEqual(stream['sinks'][0]['kind'], 'nats')
        self.assertNotIn('stream_name', stream['sinks'][0]['config'])

    def test_a_nats_push_consumer_or_written_password_is_refused(self):
        self.stream(source=textwrap.dedent('''
            connector_type: nats_js
            server_url: nats://nats:4222
            subject: orders.new
            consumer_type: PUSH
            user_credentials: [reader, hunter2]
        '''))  # pragma: allowlist secret
        problems = self.problems()
        self.assertIn('NATS settings need stream_name', problems)
        self.assertIn('pull consumer', problems)
        self.assertIn('NATS password or seed is written in the file', problems)

    def test_event_streams_credentials_stay_a_reference(self):
        self.stream(source=textwrap.dedent('''
            connector_type: kafka
            event_streams_credentials: "{{ env_var('EVENT_STREAMS_CREDENTIALS') }}"
            topic: orders
            consumer_group: scorer
        '''))
        captured = export.capture(self.repo_path, [self.pipeline.uuid])
        config = captured.manifest['pipelines'][0]['stream']['source']['config']
        self.assertIn('EVENT_STREAMS_CREDENTIALS', json.dumps(config['event_streams_credentials']))

    def test_event_streams_credentials_written_in_the_file_are_refused(self):
        self.stream(source=textwrap.dedent('''
            connector_type: kafka
            event_streams_credentials: '{"api_key": "k", "kafka_brokers_sasl": ["b:9093"]}'
            topic: orders
            consumer_group: scorer
        '''))  # pragma: allowlist secret
        self.assertIn('event_streams_credentials is written in the file', self.problems())

    def test_mongodb_streams_keep_their_settings_and_refuse_written_passwords(self):
        self.stream(
            source=textwrap.dedent('''
                connector_type: mongodb
                connection_str: "{{ env_var('MONGO_URL') }}"
                database: shop
                collection: orders
                batch_size: 50
                full_document: updateLookup
            '''),
            sink=textwrap.dedent('''
                connector_type: mongodb
                connection_string: mongodb://mongo:27017
                database_name: shop
                collection_name: states
                unique_constraints: [order]
            '''),
        )
        captured = export.capture(self.repo_path, [self.pipeline.uuid])
        stream = captured.manifest['pipelines'][0]['stream']
        self.assertEqual(stream['source']['kind'], 'mongodb')
        self.assertEqual(stream['source']['config']['full_document'], 'updateLookup')
        self.assertEqual(stream['batch']['max_records'], 50)
        self.assertEqual(stream['sinks'][0]['config']['unique_constraints'], ['order'])

    def test_a_mongodb_password_written_in_the_file_is_refused(self):
        self.stream(sink=textwrap.dedent('''
            connector_type: mongodb
            connection_string: mongodb://writer:hunter2@mongo:27017
            database_name: shop
            collection_name: states
        '''))  # pragma: allowlist secret
        self.assertIn('connection_string holds a password written in the file',
                      self.problems())

    def test_a_start_offset_with_partitions_is_kept(self):
        self.stream(source=textwrap.dedent(SOURCE) + textwrap.dedent('''
            offset:
              type: int
              value: 5
              partitions:
                - {topic: orders, partition: 0}
        '''))
        captured = export.capture(self.repo_path, [self.pipeline.uuid])
        config = captured.manifest['pipelines'][0]['stream']['source']['config']
        self.assertEqual(config['offset'], dict(type='int', value=5,
                                                partitions=[dict(topic='orders', partition=0)]))

    def test_include_metadata_is_kept_for_the_kafka_source(self):
        self.stream(source=textwrap.dedent(SOURCE) + 'include_metadata: true\n')
        captured = export.capture(self.repo_path, [self.pipeline.uuid])
        config = captured.manifest['pipelines'][0]['stream']['source']['config']
        self.assertIs(config['include_metadata'], True)

    def test_raw_value_messages_go_to_the_blocks_as_bytes(self):
        self.stream(source=textwrap.dedent(SOURCE)
                    + 'serde_config:\n  serialization_method: RAW_VALUE\n')
        captured = export.capture(self.repo_path, [self.pipeline.uuid])
        source = captured.manifest['pipelines'][0]['stream']['source']['config']
        self.assertEqual(source['serde_config'], dict(serialization_method='RAW_VALUE'))

    def test_avro_without_a_registry_or_with_a_written_password_is_refused(self):
        self.stream(source=textwrap.dedent(SOURCE) + textwrap.dedent('''
            serde_config:
              serialization_method: AVRO
              schema_registry_password: hunter2
        '''))  # pragma: allowlist secret
        problems = self.problems()
        self.assertIn('AVRO messages need serde_config.schema_registry_url', problems)
        self.assertIn('serde_config.schema_registry_password is written in the file', problems)

    def test_a_sink_on_the_source_next_to_transformers_is_refused(self):
        source = self.stream()
        self.add('raw', 'data_exporter', PRINT, upstream=[source], language='yaml')
        self.assertIn("writes the source's messages next to transformers", self.problems())

    def test_cloud_secrets_in_connector_settings_are_fetched_by_the_service(self):
        self.stream(sink=textwrap.dedent(SINK)
                    + "sasl_config:\n  password: \"{{ aws_secret_var('kafka/pw') }}\"\n")
        captured = export.capture(self.repo_path, [self.pipeline.uuid])
        sink = captured.manifest['pipelines'][0]['stream']['sinks'][0]
        self.assertEqual(sink['config']['sasl_config']['password'],
                         {'$parts': [{'env': 'AWS_SECRET_KAFKA_PW'}]})
        variable = next(v for v in captured.manifest['environment']
                        if v['name'] == 'AWS_SECRET_KAFKA_PW')
        self.assertEqual(variable['source'], 'aws:kafka/pw')
        self.assertTrue(variable['secret'])

    def test_invalid_yaml_is_a_problem_not_a_crash(self):
        self.stream(source='connector_type: kafka\ntopic: [orders\n')
        self.assertIn('its YAML is not valid', self.problems())

    def test_variables_too_large_for_64_bits_are_refused(self):
        self.stream()
        self.pipeline.variables = dict(customer=123456789012345678901234567890, fine=2**63)
        self.pipeline.save()

        problems = self.problems()

        self.assertIn('variable customer: 123456789012345678901234567890 is too large', problems)
        self.assertNotIn('variable fine', problems)


class DeltaSinkExportTest(StreamExportTestCase):
    DELTA = '''
connector_type: delta
table: s3://lake/scores
storage_options:
  AWS_REGION: us-east-1
'''

    def test_delta_sinks_export_to_the_delta_sink_with_its_feature(self):
        self.stream(sink=textwrap.dedent('''
            connector_type: delta
            table: s3://lake/orders
            storage_options:
              AWS_REGION: us-east-1
              AWS_ALLOW_HTTP: true
              AWS_SECRET_ACCESS_KEY: "{{ env_var('AWS_SECRET_ACCESS_KEY') }}"
            create_table: true
            columns:
              amount: decimal(10, 2)
            partition_by: [region]
            rescued_data_column: _rescued_data
        '''))
        captured = export.capture(self.repo_path, [self.pipeline.uuid])
        sink = captured.manifest['pipelines'][0]['stream']['sinks'][0]
        self.assertEqual(sink['kind'], 'delta')
        self.assertEqual(sink['config']['table'], 's3://lake/orders')
        self.assertEqual(sink['config']['partition_by'], ['region'])
        self.assertEqual(sink['config']['rescued_data_column'], '_rescued_data')
        self.assertIn('delta', captured.engine_features)

    def test_written_credentials_and_settings_delta_lacks_are_refused(self):
        self.stream(sink=textwrap.dedent('''
            connector_type: delta
            table: s3://lake/orders
            storage_options:
              AWS_SECRET_ACCESS_KEY: plain-secret
            columns:
              id: uuid
            partition_by: [day(ts)]
            expire_snapshots: {older_than: 1d}
        '''))  # pragma: allowlist secret
        problems = self.problems()
        self.assertIn('unknown Delta settings expire_snapshots', problems)
        self.assertIn('storage_options.AWS_SECRET_ACCESS_KEY is written in the file', problems)
        self.assertIn('uuid is not a type', problems)

    def test_kafka_to_one_delta_table_exports_exactly_once(self):
        self.stream(source=SOURCE + '    delivery: exactly_once\n', sink=self.DELTA)
        captured = export.capture(self.repo_path, [self.pipeline.uuid])
        [pipeline] = captured.manifest['pipelines']
        self.assertEqual(pipeline['stream']['delivery'], 'exactly_once')
        self.assertTrue(any("table's log" in note for note in captured.notes), captured.notes)

    def test_two_delta_outputs_cannot_commit_exactly_once(self):
        self.stream(source=SOURCE + '    delivery: exactly_once\n', sink=self.DELTA)
        clean = self.pipeline.get_block(f'{self.pipeline.uuid}_clean')
        self.add('more', 'data_exporter', self.DELTA, upstream=[clean], language='yaml')
        self.assertIn('one Delta sink and no dead letters', self.problems())

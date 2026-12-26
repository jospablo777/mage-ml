import importlib.util
import tempfile
import unittest
from pathlib import Path

from mage_ai.streaming.sinks.sink_factory import SinkFactory
from mage_ai.tests.base_test import TestCase


@unittest.skipUnless(importlib.util.find_spec('deltalake'), 'deltalake is not installed')
class DeltaSinkTest(TestCase):
    """Editor runs append each batch to the table with deltalake, in a folder here."""

    def setUp(self):
        super().setUp()
        self.dir = tempfile.TemporaryDirectory()
        self.addCleanup(self.dir.cleanup)

    def uri(self, name: str) -> str:
        return str(Path(self.dir.name) / name)

    def sink(self, **settings):
        return SinkFactory.get_sink(dict(connector_type='delta', **settings))

    def rows(self, name: str):
        from deltalake import DeltaTable

        table = DeltaTable(self.uri(name)).to_pyarrow_table(engine='datafusion')
        return sorted(table.to_pylist(), key=lambda r: r['id'])

    def test_a_number_in_a_time_column_needs_its_unit(self):
        # Arrow read epoch milliseconds as microseconds: today became January 1970.
        settings = dict(table=self.uri('timed'), create_table=True,
                        columns=dict(at='timestamp', day='date'))
        messages = [
            dict(id=1, at=1766700000123, day=1766700000123),
            dict(id=2, at='2025-12-25T22:00:00Z', day='2025-12-25'),
        ]
        with self.assertRaisesRegex(ValueError, 'column at is a time .* Set timestamp_unit'):
            self.sink(**settings).batch_write(messages)
        self.sink(**settings, timestamp_unit='ms').batch_write(messages)
        rows = self.rows('timed')
        self.assertEqual([r['at'].isoformat() for r in rows],
                         ['2025-12-25T22:00:00.123000+00:00', '2025-12-25T22:00:00+00:00'])
        self.assertEqual([r['day'].isoformat() for r in rows], ['2025-12-25', '2025-12-25'])
        with self.assertRaisesRegex(ValueError, 'timestamp_unit is s, ms, us or ns'):
            self.sink(**settings, timestamp_unit='minutes')

    def test_a_table_is_created_from_the_first_batch_and_appended_to(self):
        from deltalake import DeltaTable

        from mage_ai.streaming.sinks.delta import DeltaSink

        sink = self.sink(
            table=self.uri('events'), create_table=True,
            columns=dict(ts='timestamp', amount='decimal(10, 2)'), partition_by=['region'],
        )
        self.assertIsInstance(sink, DeltaSink)
        sink.batch_write([
            dict(id=1, region='eu', ts='2026-11-27T10:00:00Z', tags=['a', 'b'], amount=2),
            dict(data=dict(id=2, region='us', ts='2026-11-28T09:00:00Z', amount='2.5'),
                 metadata=dict(key='x')),
        ])
        sink.batch_write([dict(id=3, region='eu', unknown='left out')])

        table = DeltaTable(self.uri('events'))
        self.assertEqual(
            [(f.name, str(f.type)) for f in table.schema().fields],
            [('id', 'PrimitiveType("long")'), ('region', 'PrimitiveType("string")'),
             ('ts', 'PrimitiveType("timestamp")'), ('tags', 'PrimitiveType("string")'),
             ('amount', 'PrimitiveType("decimal(10,2)")')],
        )
        self.assertEqual(table.metadata().partition_columns, ['region'])
        rows = self.rows('events')
        self.assertEqual(
            [(r['id'], r['region'], r['tags'], str(r['amount'])) for r in rows],
            [(1, 'eu', '["a", "b"]', '2.00'), (2, 'us', None, '2.50'), (3, 'eu', None, 'None')],
        )
        self.assertEqual(rows[0]['ts'].isoformat(), '2026-11-27T10:00:00+00:00')
        self.assertEqual(table.version(), 2)

    def test_a_missing_table_and_bad_settings_are_refused(self):
        sink = self.sink(table=self.uri('missing'))
        with self.assertRaisesRegex(ValueError, 'does not exist'):
            sink.batch_write([dict(id=1)])
        with self.assertRaisesRegex(ValueError, 'need table'):
            self.sink(table=' ')
        with self.assertRaisesRegex(ValueError, 'is not a type'):
            self.sink(table='/t', columns=dict(ts='datetime'))
        with self.assertRaisesRegex(ValueError, "partitions by a column's values"):
            self.sink(table='/t', partition_by=['day(ts)'])
        with self.assertRaisesRegex(ValueError, 'is not text'):
            self.sink(table='/t', storage_options=dict(AWS_REGION=['us']))
        # Rescued data is the engine's; the Python executor says so instead of ignoring it.
        with self.assertRaisesRegex(ValueError, 'rescued_data_column runs on the engine'):
            self.sink(table='/t', rescued_data_column='_rescued')
        with self.assertRaisesRegex(ValueError, 'schema_evolution runs on the engine'):
            self.sink(table='/t', schema_evolution='add_columns')

    def test_text_columns_take_other_values_as_json_and_partitions_need_their_column(self):
        sink = self.sink(table=self.uri('notes'), create_table=True, columns=dict(note='string'))
        sink.batch_write([dict(id=1, note=True), dict(id=2, note=2.5), dict(id=3, note='x')])
        self.assertEqual([r['note'] for r in self.rows('notes')], ['true', '2.5', 'x'])

        sink = self.sink(table=self.uri('parts'), create_table=True, partition_by=['day'])
        with self.assertRaisesRegex(ValueError, 'first messages have no day; give its type'):
            sink.batch_write([dict(id=1)])

    def test_a_table_another_writer_changed_is_written_as_it_is_now(self):
        first = self.sink(table=self.uri('shared'), create_table=True)
        first.batch_write([dict(id=1, name='a')])
        second = self.sink(table=self.uri('shared'))
        second.batch_write([dict(id=2, name='b')])
        first.batch_write([dict(id=3, name='c')])
        self.assertEqual([r['name'] for r in self.rows('shared')], ['a', 'b', 'c'])

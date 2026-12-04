import tempfile
import unittest
from pathlib import Path

import pyarrow as pa
from deltalake import DeltaTable

from mage_integrations.destinations.delta_lake.base import DeltaLake, records_to_table
from mage_integrations.destinations.delta_lake_azure import (
    container_name,
    delta_log_prefix,
)

PROPERTIES = {
    'id': {'type': ['integer']},
    'k': {'type': ['null', 'string']},
    'n': {'type': ['null', 'number']},
    'b': {'type': ['null', 'boolean']},
    'o': {'type': ['null', 'object']},
    'text': {'anyOf': [{'type': ['null']}, {'type': ['string']}]},
}


class LocalDeltaLake(DeltaLake):
    """The Delta Lake destination on a folder, as the S3 and Azure ones write."""

    def build_storage_options(self):
        return {}

    def build_table_uri(self, stream):
        return self.config['path']

    def check_and_create_delta_log(self, stream):
        return (Path(self.config['path']) / '_delta_log').exists()

    def test_connection(self):
        pass


def write(destination, stream, records):
    destination.export_batch_data([dict(record=dict(r)) for r in records], stream)


class RecordsToTableTests(unittest.TestCase):
    def test_columns_take_the_schema_types(self):
        table = records_to_table(
            [dict(id=1, k=2, n=3, b=True, o={'a': [1, None]}, text=1.5),
             dict(id=2.0, k=True, n=None, o=[1], extra='not in the schema')],
            PROPERTIES,
        )
        self.assertEqual(
            [(f.name, str(f.type)) for f in table.schema],
            [('id', 'int64'), ('k', 'string'), ('n', 'double'), ('b', 'bool'),
             ('o', 'string'), ('text', 'string')],
        )
        self.assertEqual(table.to_pylist(), [
            dict(id=1, k='2', n=3.0, b=True, o='{"a": [1, null]}', text='1.5'),
            dict(id=2, k='True', n=None, b=None, o='[1]', text=None),
        ])

    def test_a_type_written_as_a_string(self):
        """I-685: 'integer' was read as its letters, so the column was text."""
        table = records_to_table([dict(a=1, b=1.5)], {
            'a': {'type': 'integer'}, 'b': {'anyOf': [{'type': 'null'}, {'type': 'number'}]},
        })
        self.assertEqual([str(f.type) for f in table.schema], ['int64', 'double'])

    def test_a_float_with_a_fraction_in_an_integer_column_fails(self):
        """I-683: pyarrow wrote 2.5 as 2."""
        with self.assertRaisesRegex(ValueError, 'Column id is an integer column; 2.5'):
            records_to_table([dict(id=2.5)], PROPERTIES)

    def test_values_of_another_type_fail(self):
        for value in (True, '3'):
            with self.assertRaises((pa.ArrowInvalid, pa.ArrowTypeError)):
                records_to_table([dict(id=value)], PROPERTIES)
        with self.assertRaises(pa.ArrowInvalid):
            records_to_table([dict(b=1)], PROPERTIES)


class WritesTests(unittest.TestCase):
    def setUp(self):
        self.folder = tempfile.TemporaryDirectory()
        self.path = str(Path(self.folder.name) / 'table')

    def tearDown(self):
        self.folder.cleanup()

    def destination(self, **config):
        destination = LocalDeltaLake(config=dict(path=self.path, table='t', **config))
        destination.schemas = dict(s=dict(properties=dict(
            id={'type': ['integer']}, k={'type': ['string']})))
        destination.partition_keys = dict(s=config.get('partition_keys', []))
        return destination

    def rows(self):
        table = pa.table(DeltaTable(self.path).to_pyarrow_dataset().to_table(columns=['id', 'k']))
        return sorted((r['id'], r['k']) for r in table.to_pylist())

    def test_overwrite_replaces_the_table_once_per_sync(self):
        first = self.destination()
        write(first, 's', [dict(id=1, k='a')])
        second = self.destination(mode='overwrite')
        write(second, 's', [dict(id=2, k='a')])
        write(second, 's', [dict(id=3, k='b')])
        self.assertEqual(self.rows(), [(2, 'a'), (3, 'b')])

    def test_overwrite_replaces_each_partition_once_per_sync(self):
        write(self.destination(partition_keys=['k']), 's',
              [dict(id=1, k='a'), dict(id=2, k='b')])
        destination = self.destination(mode='overwrite', partition_keys=['k'])
        write(destination, 's', [dict(id=3, k='a')])
        write(destination, 's', [dict(id=4, k='a'), dict(id=5, k='c')])
        self.assertEqual(self.rows(), [(2, 'b'), (3, 'a'), (4, 'a'), (5, 'c')])


class AzureTests(unittest.TestCase):
    def test_the_delta_log_is_under_the_table_path(self):
        """I-684: the log was looked for at the container's root."""
        self.assertEqual(
            delta_log_prefix('abfss://lake@account.dfs.core.windows.net/sales/orders'),
            'sales/orders/_delta_log/',
        )
        self.assertEqual(delta_log_prefix('abfss://lake@account.dfs.core.windows.net'),
                         '_delta_log/')

    def test_the_container_of_every_uri_form(self):
        """I-686: abfs://container/path, the documented form, crashed every export."""
        for uri in ('abfss://lake@account.dfs.core.windows.net/sales',
                    'abfs://lake/sales/orders', 'az://lake/sales'):
            self.assertEqual(container_name(uri), 'lake')

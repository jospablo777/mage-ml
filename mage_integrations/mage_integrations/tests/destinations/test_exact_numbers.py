import datetime
import io
import json
import unittest
from decimal import Decimal
from unittest.mock import MagicMock

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from mage_integrations.destinations.amazon_s3 import AmazonS3
from mage_integrations.destinations.exact_numbers import (
    FLOAT,
    TEXT,
    ExactFloat,
    decide_forms,
    exact_form,
    exact_frame,
    footer_types,
    parse_float,
    write_parquet,
)

PRICE = {'type': ['null', 'number'], 'format': 'decimal', 'multipleOf': 0.01}


class ParseFloatTests(unittest.TestCase):
    def test_a_number_a_float_holds_is_a_float(self):
        for text in ('12.34', '0.1', '1e300', '-0.0', '123456789012345.6'):
            value = parse_float(text)
            self.assertIs(type(value), float, text)
            self.assertEqual(value, float(text))

    def test_a_number_a_float_cannot_hold_keeps_its_text(self):
        value = parse_float('1234567890123456.78')
        self.assertIsInstance(value, ExactFloat)
        self.assertEqual(value, 1234567890123456.8)
        self.assertEqual(value.text, '1234567890123456.78')
        self.assertEqual(json.dumps(value), '1234567890123456.8')


class ExactFormTests(unittest.TestCase):
    def test_forms(self):
        def form(**prop):
            return exact_form(dict(type=['null', 'number'], **prop))

        self.assertEqual(form(format='decimal', multipleOf=0.01), 2)
        self.assertEqual(form(format='decimal', multipleOf=1), 0)
        self.assertEqual(form(format='decimal', multipleOf=0.0001), 4)
        self.assertEqual(form(format='decimal', multipleOf=1e-05), 5)
        self.assertEqual(form(format='decimal', multipleOf=1e-38), 38)
        self.assertEqual(form(format='decimal', multipleOf=1e-39), TEXT)
        self.assertEqual(form(format='decimal', multipleOf=0.02), TEXT)
        self.assertEqual(form(format='decimal'), TEXT)
        self.assertIsNone(form(multipleOf=0.01))
        self.assertIsNone(form(format='date-time'))


def written(df, decimals):
    buffer = io.BytesIO()
    write_parquet(df, buffer, decimals)
    return pq.read_table(io.BytesIO(buffer.getvalue()))


class ExactFrameTests(unittest.TestCase):
    def test_a_scale_is_a_decimal_with_every_digit(self):
        records = [{'p': parse_float('1234567890123456.78')}, {'p': 12.5}, {'p': None},
                   {'p': 7}, {'p': parse_float('0.075')}, {'p': -0.075}, {'p': -0.0}]
        df = pd.DataFrame(records)
        table = written(df, exact_frame(df, records, {'p': 2}, 'parquet'))
        self.assertEqual(table.schema.field('p').type, pa.decimal128(38, 2))
        self.assertEqual(table.column('p').to_pylist(), [
            Decimal('1234567890123456.78'), Decimal('12.50'), None, Decimal('7.00'),
            Decimal('0.08'), Decimal('-0.08'), Decimal('0.00'),
        ])
        pandas = json.loads(table.schema.metadata[b'pandas'])
        column = next(c for c in pandas['columns'] if c['name'] == 'p')
        self.assertEqual((column['pandas_type'], column['numpy_type'], column['metadata']),
                         ('decimal', 'object', {'precision': 38, 'scale': 2}))
        self.assertEqual(pandas['index_columns'][0]['kind'], 'range')

    def test_csv_gets_the_digits(self):
        records = [{'p': 1e-08}, {'p': parse_float('1234567890123456.78')}, {'p': None}]
        df = pd.DataFrame(records)
        exact_frame(df, records, {'p': 8}, 'csv')
        self.assertEqual(df.to_csv(index=False).splitlines(),
                         ['p', '0.00000001', '1234567890123456.78000000', '""'])

    def test_without_a_scale_the_text_is_kept(self):
        records = [{'p': parse_float('12345678901234567890.123456789')}, {'p': 1e16},
                   {'p': 3}, {'p': None}]
        df = pd.DataFrame(records)
        table = written(df, exact_frame(df, records, {'p': TEXT}, 'parquet'))
        self.assertEqual(table.column('p').to_pylist(),
                         ['12345678901234567890.123456789', '1e+16', '3', None])

    def test_more_digits_than_decimal128_holds_fail_naming_the_column(self):
        records = [{'p': parse_float('1' * 37 + '.5')}]
        df = pd.DataFrame(records)
        with self.assertRaisesRegex(ValueError, r'^Column p: 1{37}\.5 is no number a '
                                                r'decimal\(38, 2\) holds\.$'):
            exact_frame(df, records, {'p': 2}, 'parquet')

    def test_float_columns_are_left_alone(self):
        records = [{'p': 1.5}]
        df = pd.DataFrame(records)
        self.assertEqual(exact_frame(df, records, {'p': FLOAT}, 'parquet'), {})
        self.assertEqual(str(df['p'].dtype), 'float64')


class ExistingFilesTests(unittest.TestCase):
    def types(self, **columns):
        return lambda: {name: arrow_type for name, arrow_type in columns.items()}

    def test_an_existing_type_is_kept(self):
        properties = {'a': PRICE, 'b': PRICE, 'c': PRICE, 'd': PRICE}
        forms = decide_forms(properties, True, 'parquet', 'lake/t', self.types(
            a=pa.float64(), b=pa.decimal128(10, 4), c=pa.large_string()), MagicMock())
        self.assertEqual(forms, {'a': FLOAT, 'b': 4, 'c': TEXT, 'd': 2})

    def test_no_files_and_csv_take_the_schema_forms(self):
        properties = {'a': PRICE}
        self.assertEqual(decide_forms(properties, True, 'parquet', 'lake/t', lambda: None,
                                      MagicMock()), {'a': 2})
        unread = MagicMock(side_effect=AssertionError('CSV reads no footer'))
        self.assertEqual(decide_forms(properties, True, 'csv', 'lake/t', unread, MagicMock()),
                         {'a': 2})

    def test_files_that_cannot_be_read_keep_floats_with_a_warning(self):
        logger = MagicMock()

        def denied():
            raise PermissionError('AccessDenied')

        forms = decide_forms({'b': PRICE, 'a': PRICE}, True, 'parquet', 'lake/t', denied,
                             logger)
        self.assertEqual(forms, {'a': FLOAT, 'b': FLOAT})
        message = logger.warning.call_args.args[0]
        self.assertIn('lake/t could not be read (AccessDenied)', message)
        self.assertIn('columns a, b are written as float64', message)

    def test_the_opt_out_writes_floats(self):
        self.assertEqual(decide_forms({'a': PRICE}, False, 'parquet', 'lake/t', lambda: None,
                                      MagicMock()), {})

    def test_footer_types_reads_only_the_footer(self):
        buffer = io.BytesIO()
        pq.write_table(pa.table({'a': pa.array([Decimal('1.25')], pa.decimal128(38, 2)),
                                 'b': [1.5]}), buffer)
        data = buffer.getvalue()
        reads = []

        def read_range(start, end):
            reads.append((start, end))
            return data[start:end]

        types = footer_types(len(data), read_range)
        self.assertEqual(types, {'a': pa.decimal128(38, 2), 'b': pa.float64()})
        self.assertEqual(len(reads), 2)
        with self.assertRaisesRegex(ValueError, 'no Parquet footer'):
            footer_types(20, lambda start, end: b'x' * (end - start))


class FakeS3:
    def __init__(self):
        self.objects = {}

    def put_object(self, Body, Bucket, Key):
        self.objects[Key] = (Body.read(), datetime.datetime.now(datetime.timezone.utc))

    def get_paginator(self, name):
        paginator = MagicMock()
        paginator.paginate = lambda Bucket, Prefix: [{'Contents': [
            dict(Key=key, Size=len(data), LastModified=when)
            for key, (data, when) in self.objects.items() if key.startswith(Prefix)]}]
        return paginator

    def get_object(self, Bucket, Key, Range):
        start, end = (int(n) for n in Range.removeprefix('bytes=').split('-'))
        return {'Body': io.BytesIO(self.objects[Key][0][start:end + 1])}


def run_s3(client, lines, **config):
    destination = AmazonS3(
        config=dict(bucket='b', object_key_path='lake', table='t', file_type='parquet',
                    **config),
        batch_processing=True,
    )
    destination.build_client = lambda: client
    destination.process(io.BytesIO(('\n'.join(lines) + '\n').encode()))


def lines(*values):
    schema = dict(type='SCHEMA', stream='s', key_properties=[],
                  schema=dict(properties=dict(p=PRICE)))
    return [json.dumps(schema)] + [
        '{"type": "RECORD", "stream": "s", "record": {"p": %s}}' % v for v in values]


class AmazonS3Tests(unittest.TestCase):
    def newest(self, client):
        key = max(client.objects, key=lambda k: client.objects[k][1])
        return pq.read_table(io.BytesIO(client.objects[key][0])).column('p')

    def test_a_decimal_column_keeps_every_digit(self):
        client = FakeS3()
        run_s3(client, lines('1234567890123456.78', '19.01', 'null'))
        column = self.newest(client)
        self.assertEqual(column.type, pa.decimal128(38, 2))
        self.assertEqual(column.to_pylist(),
                         [Decimal('1234567890123456.78'), Decimal('19.01'), None])

    def test_a_dataset_of_doubles_stays_doubles(self):
        client = FakeS3()
        run_s3(client, lines('1.5'), exact_numbers=False)
        self.assertEqual(self.newest(client).type, pa.float64())
        run_s3(client, lines('2.25'))
        self.assertEqual(len(client.objects), 2)
        self.assertEqual(self.newest(client).type, pa.float64())


class FakeBlob:
    def __init__(self, name, data, updated):
        self.name, self.data, self.updated, self.size = name, data, updated, len(data)

    def download_as_bytes(self, start, end):
        return self.data[start:end + 1]


class GoogleCloudStorageTests(unittest.TestCase):
    def test_the_newest_parquet_file_gives_the_types(self):
        from mage_integrations.destinations.google_cloud_storage import (
            GoogleCloudStorage,
        )

        def parquet(column):
            buffer = io.BytesIO()
            pq.write_table(pa.table({'p': column}), buffer)
            return buffer.getvalue()

        day = datetime.datetime(2026, 12, 1, tzinfo=datetime.timezone.utc)
        blobs = [
            FakeBlob('lake/t/a.parquet', parquet([1.5]), day),
            FakeBlob('lake/t/b.parquet', parquet(pa.array([Decimal('1.5')],
                                                           pa.decimal128(38, 3))),
                     day + datetime.timedelta(days=1)),
            FakeBlob('lake/t/c.csv', b'p\n1\n', day + datetime.timedelta(days=2)),
        ]
        client = MagicMock()
        client.list_blobs = lambda bucket, prefix: [b for b in blobs if b.name.startswith(prefix)]
        destination = GoogleCloudStorage(config=dict(bucket='b', file_type='parquet'))
        destination.build_client = lambda: client
        self.assertEqual(destination.newest_parquet_types('lake/t'),
                         {'p': pa.decimal128(38, 3)})
        self.assertIsNone(destination.newest_parquet_types('lake/other'))

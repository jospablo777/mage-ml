"""
Block outputs written to Mage's variable storage and read back, for each pandas and
Polars dtype a block can return.

Every value and dtype must come back unchanged, in full reads and in sample reads.
Outputs written by earlier versions of the storage must still read.
"""
import datetime
import decimal
import json
import os
import uuid
from unittest.mock import patch

import numpy as np
import pandas as pd
import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq
from pandas.testing import assert_frame_equal, assert_series_equal
from polars.testing import assert_frame_equal as assert_polars_frame_equal

from mage_ai.data_preparation.models.utils import infer_variable_type
from mage_ai.data_preparation.models.variable import Variable
from mage_ai.data_preparation.models.variables.constants import (
    DATAFRAME_COLUMN_TYPES_FILE,
    DATAFRAME_PARQUET_FILE,
)
from mage_ai.data_preparation.storage.local_storage import LocalStorage
from mage_ai.tests.base_test import DBTestCase

OFFSET = datetime.timezone(datetime.timedelta(hours=-6))


def pandas_columns():
    return {
        'int64': pd.Series([1, -2, 2**62], dtype='int64'),
        'int8': pd.Series([1, -128, 127], dtype='int8'),
        'uint64': pd.Series([0, 1, 2**64 - 1], dtype='uint64'),
        'Int64': pd.array([1, None, 2**63 - 1], dtype='Int64'),
        'Int8': pd.array([1, None, -128], dtype='Int8'),
        'float64': pd.Series([1.5, np.nan, np.inf], dtype='float64'),
        'float32': pd.Series([1.5, -0.0, np.nan], dtype='float32'),
        'Float64': pd.array([1.5, None, 2.25], dtype='Float64'),
        'bool': pd.Series([True, False, True]),
        'boolean': pd.array([True, None, False], dtype='boolean'),
        'str': pd.Series(['a', None, 'ñandú 🐍'], dtype='str'),
        'str_blank': pd.Series(['', None, ' '], dtype='str'),
        'string_na': pd.Series(['a', None, 'b'], dtype=pd.StringDtype('pyarrow', na_value=pd.NA)),
        'category': pd.Categorical(['x', None, 'y']),
        'category_unused': pd.Categorical(['a', 'a', None], categories=['a', 'b', 'c']),
        'category_ordered': pd.Categorical(
            ['lo', 'hi', 'lo'], categories=['lo', 'hi'], ordered=True,
        ),
        'category_int': pd.Categorical([1, 2, None]),
        'category_float': pd.Categorical([1.5, None, 2.5]),
        'category_bool': pd.Categorical([True, False, None]),
        'category_dates': pd.Categorical(pd.to_datetime(['2024-01-01', None, '2024-01-01'])),
        'cut': pd.cut(pd.Series([1, 5, 9]), bins=[0, 3, 6, 10]),
        'datetime_ns': pd.Series(
            pd.to_datetime(['2024-01-01 00:00:00.123456789', None, '1677-09-22'], format='ISO8601'),
            dtype='datetime64[ns]',
        ),
        'datetime_us': pd.Series(
            [datetime.datetime(1, 1, 1), None, datetime.datetime(9999, 12, 31, 23, 59, 59, 999999)],
            dtype='datetime64[us]',
        ),
        'datetime_s': pd.Series(
            [datetime.datetime(2024, 1, 1), None, datetime.datetime(3000, 1, 1)],
            dtype='datetime64[s]',
        ),
        'datetime_utc': pd.to_datetime(['2024-01-01', None, '2024-06-01']).tz_localize('UTC'),
        'datetime_named_tz': pd.to_datetime(['2024-03-10 01:30', None, '2024-11-03 01:30'])
        .tz_localize('America/New_York', ambiguous=True),
        'datetime_offset': pd.Series(
            [pd.Timestamp('2024-01-01', tz=OFFSET), None, pd.Timestamp('2024-01-02', tz=OFFSET)],
        ),
        'timedelta': pd.to_timedelta(['1 days 00:00:00.000001', None, '-3 hours']),
        'period': pd.Series(pd.period_range('2024-01', periods=3, freq='M')),
        'interval': pd.Series(pd.interval_range(0, 3)),
        'sparse': pd.Series(pd.arrays.SparseArray([0, 0, 1])),
        'complex': pd.Series([1 + 2j, 0j, -1.5j], dtype='complex128'),
        'object_date': pd.Series(
            [datetime.date(2024, 1, 1), None, datetime.date(1, 1, 1)], dtype=object,
        ),
        'object_time': pd.Series(
            [datetime.time(1, 2, 3, 4), None, datetime.time(23, 59)], dtype=object,
        ),
        'object_timetz': pd.Series([datetime.time(1, 2, tzinfo=OFFSET), None, None], dtype=object),
        'object_decimal': pd.Series(
            [decimal.Decimal('1.10'), None, decimal.Decimal('-1E+30')], dtype=object,
        ),
        'object_bytes': pd.Series([b'\x00a\x00', None, b''], dtype=object),
        'object_uuid': pd.Series([uuid.UUID(int=1), None, uuid.UUID(int=2**128 - 1)], dtype=object),
        'object_dict': pd.Series([{'a': 1, 'b': [1, 2]}, None, {}], dtype=object),
        'object_list': pd.Series([[1, 2], None, []], dtype=object),
        'object_nested': pd.Series([[[1], [2, 3]], None, [[]]], dtype=object),
        'object_int_and_str': pd.Series([1, 'a', None], dtype=object),
        'object_int_and_float': pd.Series([1, 2.5, None], dtype=object),
        'object_big_int': pd.Series([1, 2**70, None], dtype=object),
        'object_float_nan_and_none': pd.Series([1.5, float('nan'), None], dtype=object),
        'object_none': pd.Series([None, None, None], dtype=object),
        'arrow_int': pd.Series([1, None, 3], dtype='int64[pyarrow]'),
        'arrow_decimal': pd.Series(
            [decimal.Decimal('1.10'), None, decimal.Decimal('2.00')],
            dtype=pd.ArrowDtype(pa.decimal128(10, 2)),
        ),
        'arrow_list': pd.Series([[1, 2], None, []], dtype=pd.ArrowDtype(pa.list_(pa.int64()))),
        'arrow_struct': pd.Series(
            [{'a': 1}, None, {'a': 2}], dtype=pd.ArrowDtype(pa.struct([('a', pa.int64())])),
        ),
        'arrow_date': pd.Series(
            [datetime.date(2024, 1, 1), None, datetime.date(2024, 1, 2)],
            dtype=pd.ArrowDtype(pa.date32()),
        ),
        'arrow_binary': pd.Series([b'\x00', None, b''], dtype=pd.ArrowDtype(pa.binary())),
    }


def polars_columns():
    return {
        'i8': pl.Series([1, None, -128], dtype=pl.Int8),
        'i64': pl.Series([1, None, 2**63 - 1], dtype=pl.Int64),
        'i128': pl.Series([1, None, 2**100], dtype=pl.Int128),
        'u64': pl.Series([0, None, 2**64 - 1], dtype=pl.UInt64),
        'f32': pl.Series([1.5, None, float('nan')], dtype=pl.Float32),
        'f64': pl.Series([1.5, None, float('nan')], dtype=pl.Float64),
        'bool': pl.Series([True, None, False]),
        'str': pl.Series(['a', None, '']),
        'cat': pl.Series(['x', None, 'y'], dtype=pl.Categorical),
        'enum': pl.Series(['lo', None, 'hi'], dtype=pl.Enum(['lo', 'hi'])),
        'decimal': pl.Series(
            [decimal.Decimal('1.10'), None, decimal.Decimal('-99999999.99')],
            dtype=pl.Decimal(10, 2),
        ),
        'date': pl.Series([datetime.date(2024, 1, 1), None, datetime.date(1, 1, 1)]),
        'time': pl.Series([datetime.time(1, 2, 3, 4), None, datetime.time(23, 59)]),
        'datetime_ns': pl.Series(
            [datetime.datetime(2024, 1, 1), None, datetime.datetime(2024, 1, 2)],
            dtype=pl.Datetime('ns'),
        ),
        'datetime_ms_tz': pl.Series(
            [datetime.datetime(2024, 1, 1), None, datetime.datetime(2024, 1, 2)],
            dtype=pl.Datetime('ms', 'America/Costa_Rica'),
        ),
        'duration': pl.Series(
            [datetime.timedelta(microseconds=1), None, datetime.timedelta(days=-3)],
            dtype=pl.Duration('us'),
        ),
        'binary': pl.Series([b'\x00a\x00', None, b'']),
        'list': pl.Series([[1, 2], None, []], dtype=pl.List(pl.Int64)),
        'list_of_lists': pl.Series([[[1], [2, 3]], None, [[]]], dtype=pl.List(pl.List(pl.Int64))),
        'array': pl.Series([[1, 2], None, [3, 4]], dtype=pl.Array(pl.Int64, 2)),
        'struct': pl.Series([{'a': 1, 'b': 'x'}, None, {'a': None, 'b': None}]),
        'null': pl.Series([None, None, None], dtype=pl.Null),
    }


class VariableDtypeTest(DBTestCase):
    def variable(self, name: str, data) -> Variable:
        return Variable(
            name,
            os.path.join(self.repo_path, 'pipelines', 'dtypes'),
            'block1',
            variable_type=infer_variable_type(data)[0],
        )

    def write_and_read(self, name: str, data, **read_kwargs):
        with patch('mage_ai.data.models.manager.DataManager.writeable', return_value=False):
            with patch('mage_ai.data.models.manager.DataManager.readable', return_value=False):
                variable = self.variable(name, data)
                variable.write_data(data)
                return variable.read_data(raise_exception=True, **read_kwargs)

    def test_every_pandas_dtype_round_trips(self):
        for name, values in pandas_columns().items():
            with self.subTest(column=name):
                frame = pd.DataFrame({name: values})

                back = self.write_and_read(f'pandas_{name}', frame)
                sample = self.write_and_read(f'pandas_{name}', frame, sample=True, sample_count=2)

                assert_series_equal(back[name], frame[name], check_exact=True)
                assert_series_equal(sample[name], frame[name].iloc[:2], check_exact=True)

    def test_every_polars_dtype_round_trips(self):
        """
        Int128 comes from Int64 + UInt64 in Polars 2. pyarrow cannot read it, and the
        output used to read back as an empty frame.
        """
        for name, values in polars_columns().items():
            with self.subTest(column=name):
                frame = pl.DataFrame([values.alias(name)])

                back = self.write_and_read(f'polars_{name}', frame)
                sample = self.write_and_read(f'polars_{name}', frame, sample=True, sample_count=2)

                assert_polars_frame_equal(back, frame)
                assert_polars_frame_equal(sample, frame.head(2))

    def test_mixed_object_columns_keep_each_value(self):
        """
        Object columns were cast to the type of their first value, so 2.5 in a column
        starting with an int was stored as 2.
        """
        frame = pd.DataFrame({
            'numbers': pd.Series([1, 2.5, None], dtype=object),
            'labels': pd.Series([1, 'a', True], dtype=object),
            'big': pd.Series([2**70, -(2**70), None], dtype=object),
        })

        back = self.write_and_read('mixed', frame)

        self.assertEqual(back['numbers'].tolist()[:2], [1, 2.5])
        self.assertIs(type(back['numbers'].tolist()[0]), int)
        self.assertEqual(back['labels'].tolist(), [1, 'a', True])
        self.assertEqual(back['big'].tolist(), [2**70, -(2**70), None])

    def test_times_of_several_zones_keep_their_offsets(self):
        """
        Arrow holds one time zone per column: 00:00-06:00 next to a UTC time was read back
        as 06:00+00:00, the same instant at another wall-clock time.
        """
        central = datetime.timezone(datetime.timedelta(hours=-6))
        placed = [
            datetime.datetime(2026, 1, 1, tzinfo=datetime.timezone.utc),
            datetime.datetime(2026, 1, 1, tzinfo=central),
            None,
        ]
        frame = pd.DataFrame({'placed_at': pd.Series(placed, dtype=object)})

        back = self.write_and_read('offsets', frame)

        values = back['placed_at'].tolist()
        self.assertEqual(values[:2], placed[:2])
        self.assertEqual([v.utcoffset() for v in values[:2]],
                         [datetime.timedelta(0), datetime.timedelta(hours=-6)])
        self.assertIsNone(values[2])
        sample = self.write_and_read('offsets', frame, sample=True, sample_count=2)
        self.assertEqual(sample['placed_at'].tolist(), placed[:2])

    def test_set_frozenset_and_tuple_columns_keep_their_type(self):
        """Sets came back as numpy arrays, so a downstream block got another type."""
        frame = pd.DataFrame({
            'tags': pd.Series([{'b', 'a'}, set(), None], dtype=object),
            'frozen': pd.Series([frozenset({1, 2}), frozenset(), None], dtype=object),
            'pairs': pd.Series([(1, 'x'), (2,), None], dtype=object),
        })

        back = self.write_and_read('collections', frame)
        sample = self.write_and_read('collections', frame, sample=True, sample_count=2)

        self.assertEqual(back['tags'].tolist(), [{'a', 'b'}, set(), None])
        self.assertEqual(back['frozen'].tolist(), [frozenset({1, 2}), frozenset(), None])
        self.assertEqual(back['pairs'].tolist(), [(1, 'x'), (2,), None])
        self.assertEqual(sample['tags'].tolist(), [{'a', 'b'}, set()])
        self.assertIs(type(back['pairs'].tolist()[0]), tuple)

    def test_column_labels_and_index_round_trip(self):
        """
        Parquet needs string column names. Labels used to come back as text, so df[0] on a
        frame built from a NumPy array raised KeyError in the next block.
        """
        frames = {
            'numpy': pd.DataFrame(np.arange(6).reshape(3, 2)),
            'mixed_labels': pd.DataFrame({0: [1], 'a': [2], 2.5: [3]}),
            'aggregation': pd.DataFrame({'k': ['a', 'a', 'b'], 'v': [1, 2, 3]})
            .groupby('k')
            .agg(['sum', 'mean']),
            'pivot': pd.DataFrame({'k': ['a', 'b'], 'c': [1, 2], 'v': [3, 4]})
            .pivot(index='k', columns='c', values='v'),
            'timestamp_labels': pd.DataFrame({pd.Timestamp('2024-01-01'): [1]}),
            'named_columns': pd.DataFrame({'a': [1]}).rename_axis(columns='fields'),
            'multi_index_rows': pd.DataFrame(
                {'v': [1, 2]},
                index=pd.MultiIndex.from_tuples([('a', 1), ('b', 2)], names=['k', 'n']),
            ),
            'string_index': pd.DataFrame({'v': [1, 2]}, index=pd.Index(['x', 'y'], name='key')),
        }
        for name, frame in frames.items():
            with self.subTest(frame=name):
                assert_frame_equal(self.write_and_read(name, frame), frame, check_exact=True)
                assert_frame_equal(
                    self.write_and_read(name, frame, sample=True, sample_count=1),
                    frame.iloc[:1],
                    check_exact=True,
                )

    def test_frames_parquet_cannot_hold_are_stored_with_pickle(self):
        """
        Q0: these failed the block run. Columns that collide as text, repeated names, and a
        column of the block's own objects are stored with pickle and read back as they were.
        """
        class Thing:
            def __eq__(self, other):
                return isinstance(other, Thing)

            def __hash__(self):
                return 1

        frames = {
            'collide': pd.DataFrame([[1, 2]], columns=[1, '1']),
            'repeated': pd.DataFrame([[1, 2], [3, 4]], columns=['a', 'a']),
            'objects': pd.DataFrame({'o': [Thing(), Thing()], 'n': [1, 2]}),
        }
        for name, frame in frames.items():
            with self.subTest(name), patch('builtins.print') as printed:
                back = self.write_and_read(name, frame)
                assert_frame_equal(back, frame)
                warning = ' '.join(str(c.args[0]) for c in printed.call_args_list if c.args)
                self.assertIn('stored with pickle', warning)

    def test_a_dict_nested_deeper_than_the_sample_still_stores(self):
        """Q0: a dict nested 2,000 deep failed the block run with RecursionError."""
        import functools

        deep = functools.reduce(lambda inner, _: {'x': inner}, range(2000), {})
        back = self.write_and_read('deep', deep)
        self.assertEqual(back, deep)

    def test_series_output_keeps_values_name_and_index(self):
        """
        A Series output skipped the column types, so dicts came back as JSON text.
        """
        series = pd.Series(
            [{'a': 1}, None, {'b': [decimal.Decimal('1.5')]}],
            index=pd.Index(['x', 'y', 'z'], name='key'),
        )

        back = self.write_and_read('series', series)

        assert_series_equal(back, series, check_exact=True)
        self.assertIsNone(back.name)

    def test_series_list_keeps_each_series(self):
        """
        Series were aligned on their index labels, so Series with different indexes
        mixed up rows, and shorter integer Series were padded to float.
        """
        series_list = [
            pd.Series([2**62 + 1, 3], index=['x', 'y'], name='big'),
            pd.Series([True, False, True], name='flag'),
            pd.Series(
                [1.5],
                index=pd.to_datetime(['2024-01-01']).tz_localize('UTC'),
                name='score',
            ),
            pd.Series(pd.Categorical([1, None]), name='codes'),
        ]

        back = self.write_and_read('series_list', series_list)

        self.assertEqual(len(back), len(series_list))
        for read, written in zip(back, series_list):
            assert_series_equal(read, written, check_exact=True)

    def test_a_block_can_switch_between_pandas_and_polars_outputs(self):
        """
        The variable type of a frame comes from the metadata of the previous output, so a
        Polars frame went to the pandas writer. A Polars output also read the column types
        left by a pandas output and cast 1.75 to 1.
        """
        pandas_frame = pd.DataFrame({'x': pd.array([1, 2], dtype='Int64')})
        polars_frame = pl.DataFrame({'x': [1.75, -2.5]})

        for frame in (pandas_frame, polars_frame, pandas_frame):
            with patch('mage_ai.data.models.manager.DataManager.writeable', return_value=False):
                with patch('mage_ai.data.models.manager.DataManager.readable', return_value=False):
                    path = os.path.join(self.repo_path, 'pipelines', 'dtypes')
                    Variable('switch', path, 'block1').write_data(frame)
                    back = Variable('switch', path, 'block1').read_data(raise_exception=True)

            if isinstance(frame, pl.DataFrame):
                assert_polars_frame_equal(back, frame)
            else:
                assert_frame_equal(back, frame)

    def test_outputs_written_by_earlier_versions_still_read(self):
        """
        Earlier versions stored Decimal columns as Arrow decimals and UUID columns as
        16 bytes, with the column types Decimal and UUID.
        """
        variable = self.variable('earlier', pd.DataFrame({'a': [1]}))
        os.makedirs(variable.variable_path, exist_ok=True)
        table = pa.table({
            'amount': pa.array([decimal.Decimal('1.10'), None], type=pa.decimal128(10, 2)),
            'key': pa.array([uuid.UUID(int=1).bytes, None], type=pa.binary(16)),
        })
        pq.write_table(table, os.path.join(variable.variable_path, DATAFRAME_PARQUET_FILE))
        with open(os.path.join(variable.variable_path, DATAFRAME_COLUMN_TYPES_FILE), 'w') as f:
            json.dump({'amount': 'Decimal', 'key': 'UUID'}, f)

        with patch('mage_ai.data.models.manager.DataManager.readable', return_value=False):
            back = variable.read_data(raise_exception=True)

        self.assertEqual(back['amount'].tolist(), [decimal.Decimal('1.10'), None])
        self.assertEqual(back['key'].tolist(), [uuid.UUID(int=1), None])

    def test_storage_reads_arrow_columns_with_filters(self):
        frame = pd.DataFrame({
            'id': range(5),
            'tags': pd.Series(
                [[i] for i in range(5)], dtype=pd.ArrowDtype(pa.list_(pa.int64())),
            ),
        })
        path = os.path.join(self.repo_path, 'arrow_filters.parquet')
        frame.to_parquet(path)

        back = LocalStorage().read_parquet(path, filters=[('id', '>=', 3)])

        self.assertEqual(back['id'].tolist(), [3, 4])
        self.assertEqual(back['tags'].tolist(), [[3], [4]])
        self.assertEqual(back['tags'].dtype, frame['tags'].dtype)


class LazyFrameOutputTest(DBTestCase):
    def write_and_read(self, name, data, **read_kwargs):
        with patch('mage_ai.data.models.manager.DataManager.writeable', return_value=False):
            with patch('mage_ai.data.models.manager.DataManager.readable', return_value=False):
                path = os.path.join(self.repo_path, 'pipelines', 'lazy')
                variable = Variable(
                    name, path, 'block1', variable_type=infer_variable_type(data)[0],
                )
                variable.write_data(data)
                return Variable(name, path, 'block1').read_data(
                    raise_exception=True, **read_kwargs,
                )

    def test_lazy_output_is_a_snapshot_read_as_a_lazy_frame(self):
        """
        A LazyFrame was pickled as its query plan, so the next block ran the plan again
        and read the source file as it was at that moment.
        """
        source = os.path.join(self.repo_path, 'source.csv')
        with open(source, 'w') as f:
            f.write('id\n1\n2\n')
        lazy = pl.scan_csv(source).filter(pl.col('id') > 0)

        back = self.write_and_read('lazy', lazy)
        with open(source, 'w') as f:
            f.write('id\n99\n')

        self.assertIsInstance(back, pl.LazyFrame)
        self.assertEqual(back.collect()['id'].to_list(), [1, 2])

    def test_lazy_output_sample_and_statistics(self):
        lazy = pl.LazyFrame({'id': list(range(5)), 'name': list('abcde')})

        sample = self.write_and_read('lazy_sample', lazy, sample=True, sample_count=2)

        self.assertIsInstance(sample, pl.DataFrame)
        self.assertEqual(sample['id'].to_list(), [0, 1])

    def test_a_later_eager_output_is_read_eagerly(self):
        self.write_and_read('switch_lazy', pl.LazyFrame({'id': [1]}))

        back = self.write_and_read('switch_lazy', pl.DataFrame({'id': [2]}))

        self.assertIsInstance(back, pl.DataFrame)
        self.assertEqual(back['id'].to_list(), [2])

    def test_sets_reach_the_next_block_as_sets(self):
        """Q0: a set was stored as a JSON list and the next block received its first item."""
        for name, value in (('set', {1, 2, 3}), ('frozen', frozenset(['a']))):
            with self.subTest(name):
                self.assertEqual(self.write_and_read(name, value), value)
                self.assertIs(type(self.write_and_read(name, value)), type(value))

    def test_a_generator_is_said_to_be_left_out(self):
        with patch('builtins.print') as printed:
            self.write_and_read('gen', (i for i in range(3)))
        said = ' '.join(str(c.args[0]) for c in printed.call_args_list if c.args)
        self.assertIn('Return list(...) of it', said)

    def test_a_list_of_frames_json_cannot_hold_is_pickled(self):
        """Q0: a dynamic block's items, frames with a Period or bytes, failed the block."""
        frames = [pd.DataFrame({'p': pd.period_range('2026-01', periods=2, freq='M')}),
                  pd.DataFrame({'b': [b'\xff', b'a']})]
        with patch('builtins.print') as printed:
            back = self.write_and_read('frames', frames)
        self.assertEqual(len(back), 2)
        for original, read in zip(frames, back):
            assert_frame_equal(read, original)
        said = ' '.join(str(c.args[0]) for c in printed.call_args_list if c.args)
        self.assertIn('stored with pickle', said)

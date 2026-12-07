# ruff: noqa: E501
"""Hard values a Python block can return, by name: code that builds them (VALUE = ...)."""

VALUES = {
    'period': "pd.DataFrame({'p': pd.period_range('2026-01', periods=3, freq='M')})",
    'interval': "pd.DataFrame({'i': pd.interval_range(0, 3)})",
    'python_decimal': "pd.DataFrame({'d': [decimal.Decimal('1.10'), decimal.Decimal('2.25'), None]})",
    'arrow_decimal': "pd.DataFrame({'d': pd.Series(pa.array(['1.10', '2.25', None]).cast(pa.decimal128(12, 2)), dtype=pd.ArrowDtype(pa.decimal128(12, 2)))})",
    'object_lists': "pd.DataFrame({'l': [['a', 'b'], [], None]})",
    'object_dicts': "pd.DataFrame({'d': [{'a': 1}, {'b': [1, 2]}, None]})",
    'arrow_list': "pd.DataFrame({'l': pd.Series([['a'], ['b', 'c'], None], dtype=pd.ArrowDtype(pa.list_(pa.string())))})",
    'arrow_struct': "pd.DataFrame({'s': pd.Series([{'x': 1, 'y': 'a'}, None, {'x': 2, 'y': 'b'}], dtype=pd.ArrowDtype(pa.struct([('x', pa.int64()), ('y', pa.string())])))})",
    'tz_datetime': "pd.DataFrame({'t': pd.date_range('2026-01-01', periods=3, tz='America/Costa_Rica')})",
    'far_dates': "pd.DataFrame({'t': pd.Series(np.array(['3000-01-01', '1500-06-01', 'NaT'], dtype='datetime64[s]'))})",
    'timedelta': "pd.DataFrame({'d': pd.to_timedelta([1, 2, None], unit='h')})",
    'nan_inf': "pd.DataFrame({'f': [np.nan, np.inf, -np.inf]})",
    'bytes': "pd.DataFrame({'b': [b'\\xff\\x00', b'abc', None]})",
    'duplicate_columns': "pd.DataFrame([[1, 2], [3, 4]], columns=['a', 'a'])",
    'int_column_names': "pd.DataFrame({0: [1, 2], 1: ['x', 'y']})",
    'tuple_column_names': "pd.DataFrame({('a', 'b'): [1, 2]})",
    'multiindex_columns': "pd.DataFrame([[1, 2]], columns=pd.MultiIndex.from_tuples([('a', 'x'), ('a', 'y')]))",
    'multiindex_rows': "pd.DataFrame({'v': [1, 2]}, index=pd.MultiIndex.from_tuples([('a', 1), ('b', 2)]))",
    'empty_rows': "pd.DataFrame({'a': pd.Series([], dtype='int64')})",
    'no_columns': "pd.DataFrame(index=range(3))",
    'huge_string': "pd.DataFrame({'s': ['x' * 5_000_000, 'y']})",
    'mixed_object': "pd.DataFrame({'m': [1, 'two', 3.0, None, True]})",
    'custom_object': "pd.DataFrame({'o': [Thing(), Thing()]})",
    'complex': "pd.DataFrame({'c': [1 + 2j, 3j]})",
    'categorical_nan': "pd.DataFrame({'c': pd.Categorical(['a', None, 'b'])})",
    'sparse': "pd.DataFrame({'s': pd.arrays.SparseArray([0, 0, 1])})",
    'nullable_all_na': "pd.DataFrame({'b': pd.Series([None, None], dtype='boolean')})",
    'uuid': "pd.DataFrame({'u': [uuid.uuid4(), uuid.uuid4()]})",
    'date_objects': "pd.DataFrame({'d': [datetime.date(2026, 1, 2), None]})",
    'time_objects': "pd.DataFrame({'t': [datetime.time(10, 30), None]})",
    'unicode_names': "pd.DataFrame({'año ñ 🦀': [1], 'a.b': [2], '': [3]})",
    'wide': "pd.DataFrame(np.zeros((2, 2000)), columns=[f'c{i}' for i in range(2000)])",
    'series': "pd.Series([1, 2, 3], name='s')",
    'numpy_2d': "np.arange(6).reshape(2, 3)",
    'numpy_structured': "np.array([(1, 2.0), (3, 4.0)], dtype=[('a', 'i4'), ('b', 'f8')])",
    'list_of_dicts': "[{'a': np.int64(1), 'b': np.float32(2.5)}, {'a': 2, 'b': None}]",
    'deep_dict': "functools.reduce(lambda inner, _: {'x': inner}, range(2000), {})",
    'set_value': "{1, 2, 3}",
    'arrow_table': "pa.table({'a': [1, 2], 'b': [['x'], None]})",
    'polars_hard': "pl.DataFrame({'l': [[1, 2], None], 's': [{'a': 1}, {'a': 2}], 'd': [datetime.timedelta(hours=1), None], 'dec': [decimal.Decimal('1.5'), None], 'c': pl.Series(['x', 'y'], dtype=pl.Categorical)})",
    'polars_lazy': "pl.LazyFrame({'a': [1, 2]})",
    'generator': "(i for i in range(3))",
    'none': "None",
}

PRELUDE = '''import datetime
import decimal
import functools
import uuid

import numpy as np
import pandas as pd
import polars as pl
import pyarrow as pa


class Thing:
    def __repr__(self):
        return 'Thing()'
'''

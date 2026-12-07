"""
The Rust kernels of the output analysis (column_atlas_native): each gives what one Python
function gives, as the same JSON once stored. A kernel takes int64, float64 and bool
columns, datetimes, and text (pandas str columns, object columns of str only); for any
other column, or when the kernel fails, the caller runs its Python code.
MAGE_ANALYSIS_NATIVE=off turns the kernels off.
"""

from __future__ import annotations

import json
import os
from typing import Any, Dict, List, Optional

from mage_ai.data_cleaner.column_types.constants import ColumnType
from mage_ai.shared.loaded import lazy_module

np = lazy_module('numpy')
pd = lazy_module('pandas')
pa = lazy_module('pyarrow')

UNAVAILABLE = object()

NUMBER_SUMMARY = frozenset([ColumnType.NUMBER, ColumnType.NUMBER_WITH_DECIMALS])
CATEGORY_SUMMARY = frozenset([
    ColumnType.CATEGORY,
    ColumnType.CATEGORY_HIGH_CARDINALITY,
    ColumnType.TRUE_OR_FALSE,
])


def enabled() -> bool:
    return (os.getenv('MAGE_ANALYSIS_NATIVE') or '').strip().lower() not in (
        'off', '0', 'false'
    )


def _kernels():
    try:
        import column_atlas_native
    except ImportError:
        return None
    return column_atlas_native


def arrow_column(series: pd.Series) -> Optional[pa.Array]:
    """The column as Arrow, or None when a kernel does not take it."""
    dtype = series.dtype
    if dtype == np.int64 or dtype == np.float64 or dtype == np.bool_:
        return pa.array(series.to_numpy(), from_pandas=False)
    if isinstance(dtype, pd.DatetimeTZDtype) or (
        isinstance(dtype, np.dtype) and dtype.kind == 'M'
    ):
        return pa.array(series, from_pandas=True)
    if isinstance(dtype, pd.StringDtype):
        return pa.array(series, type=pa.large_string(), from_pandas=True)
    if isinstance(dtype, np.dtype) and dtype.kind == 'O':
        kind = pd.api.types.infer_dtype(series, skipna=True)
        if kind in ('string', 'empty'):
            return pa.array(series, type=pa.large_string(), from_pandas=True)
        if kind == 'boolean':
            return pa.array(series, type=pa.bool_(), from_pandas=True)
    return None


def ipc_frame(columns: List[pd.Series]) -> Optional[bytes]:
    """The columns as an Arrow IPC stream, named c0, c1, ...; None when one is not taken."""
    arrays = []
    for series in columns:
        array = arrow_column(series)
        if array is None:
            return None
        arrays.append(array)
    table = pa.Table.from_arrays(arrays, names=[f'c{i}' for i in range(len(arrays))])
    sink = pa.BufferOutputStream()
    with pa.ipc.new_stream(sink, table.schema) as writer:
        writer.write_table(table)
    return sink.getvalue().to_pybytes()


def _counts(pairs: List[List[Any]]) -> Dict:
    return {key: count for key, count in pairs}


def time_series(df: pd.DataFrame, features: List[Dict], datetime_column: str):
    """charts.build_time_series_data, or UNAVAILABLE."""
    if not enabled() or not df.columns.is_unique:
        return UNAVAILABLE
    kernels = _kernels()
    if kernels is None or not hasattr(kernels, 'analysis_time_series'):
        return UNAVAILABLE
    uuids = [feature['uuid'] for feature in features]
    if len(set(uuids)) != len(uuids):
        # Python appends both features' points to one chart.
        return UNAVAILABLE
    kinds = []
    for feature in features:
        column_type = feature['column_type']
        if column_type in NUMBER_SUMMARY:
            kinds.append('number')
        elif column_type in CATEGORY_SUMMARY:
            kinds.append('category')
        else:
            return UNAVAILABLE
    try:
        columns = [df[datetime_column]] + [df[feature['uuid']] for feature in features]
        data = ipc_frame(columns)
        if data is None:
            return UNAVAILABLE
        result = kernels.analysis_time_series(
            data,
            'c0',
            json.dumps([[f'c{i + 1}', kind] for i, kind in enumerate(kinds)]),
        )
    except Exception:
        return UNAVAILABLE
    if result is None:
        return None
    charts = {}
    for (_, chart), feature in zip(json.loads(result), features):
        chart['x_metadata']['label'] = datetime_column
        for point in chart['y']:
            if 'value_counts' in point:
                point['value_counts'] = _counts(point['value_counts'])
        charts[feature['uuid']] = chart
    return charts


def text_statistics(series: pd.Series):
    """
    The TEXT statistics of StatisticsCalculator for a column of text with no nulls, as
    {name: value} in the order Python sets them, or UNAVAILABLE.
    """
    if not enabled() or len(series) == 0:
        return UNAVAILABLE
    kernels = _kernels()
    if kernels is None or not hasattr(kernels, 'analysis_text_statistics'):
        return UNAVAILABLE
    try:
        array = arrow_column(series)
        if array is None or not pa.types.is_large_string(array.type) or array.null_count:
            return UNAVAILABLE
        result = kernels.analysis_text_statistics(_single_column_ipc(array))
    except Exception:
        return UNAVAILABLE
    if result is None:
        return UNAVAILABLE
    statistics = json.loads(result)
    statistics['word_distribution'] = _counts(statistics['word_distribution'])
    return statistics


def _single_column_ipc(array: pa.Array) -> bytes:
    table = pa.Table.from_arrays([array], names=['c0'])
    sink = pa.BufferOutputStream()
    with pa.ipc.new_stream(sink, table.schema) as writer:
        writer.write_table(table)
    return sink.getvalue().to_pybytes()


def infer_text_type(series: pd.Series, column_name, category_threshold, patterns: Dict):
    """
    column_type_detector.infer_object_type for a column of text: a ColumnType, or
    UNAVAILABLE (other values, a column name that is not text, or a column of integers
    in text, whose type Python finds with an int64 cast).
    """
    if not enabled() or not isinstance(column_name, str):
        return UNAVAILABLE
    if not isinstance(category_threshold, int) or category_threshold < 0:
        return UNAVAILABLE
    kernels = _kernels()
    if kernels is None or not hasattr(kernels, 'analysis_infer_text_type'):
        return UNAVAILABLE
    try:
        array = arrow_column(series)
        if array is None or not pa.types.is_large_string(array.type):
            return UNAVAILABLE
        inferred = kernels.analysis_infer_text_type(
            _single_column_ipc(array),
            column_name,
            category_threshold,
            json.dumps(patterns),
        )
    except Exception:
        return UNAVAILABLE
    if inferred is None:
        return UNAVAILABLE
    return ColumnType(inferred)


def capitalization(series: pd.Series, unfiltered_length):
    """
    StandardizeCapitalizationSubRule.evaluate on the column's non-null values:
    'uppercase', 'lowercase', None for no suggestion, or UNAVAILABLE.
    """
    if not enabled() or len(series) == 0:
        return UNAVAILABLE
    if not isinstance(unfiltered_length, (int, np.integer)) or unfiltered_length <= 0:
        return UNAVAILABLE
    kernels = _kernels()
    if kernels is None or not hasattr(kernels, 'analysis_capitalization'):
        return UNAVAILABLE
    try:
        array = arrow_column(series)
        if array is None or not pa.types.is_large_string(array.type) or array.null_count:
            return UNAVAILABLE
        return kernels.analysis_capitalization(_single_column_ipc(array), int(unfiltered_length))
    except Exception:
        return UNAVAILABLE


# Statistics Python keeps as dicts; the kernel gives them as [[key, value], ...].
DICT_STATISTICS = frozenset([
    'value_counts', 'box_plot_data', 'word_distribution', 'invalid_value_distribution',
    'domain_distribution',
])
# The types whose values find_syntax_errors checks on text, and their patterns.
PATTERN_CHECKED = {
    ColumnType.EMAIL: lambda detector: detector.REGEX_EMAIL_PATTERN,
    ColumnType.PHONE_NUMBER: lambda detector: detector.REGEX_PHONE_NUMBER_PATTERN,
    ColumnType.ZIP_CODE: lambda detector: detector.REGEX_ZIP_CODE_PATTERN,
}


def _null_semantics(series: pd.Series):
    """
    How the column's nulls show in Python's statistics: str() of the null as a value-count
    key, and whether `null in [None, np.nan]` holds (the mode skips it). None when the
    nulls are of several kinds.
    """
    dtype = series.dtype
    if isinstance(dtype, pd.DatetimeTZDtype) or (isinstance(dtype, np.dtype) and dtype.kind == 'M'):
        return 'NaT', False
    if isinstance(dtype, pd.StringDtype):
        return 'nan', True
    if isinstance(dtype, np.dtype) and dtype.kind == 'O':
        nulls = series[series.isna()]
        if len(nulls) == 0:
            return 'nan', True
        if all(value is None for value in nulls):
            return 'None', True
        if all(value is np.nan for value in nulls):
            return 'nan', True
        if all(isinstance(value, float) for value in nulls):
            return 'nan', False
        return None
    return 'nan', False


def column_statistics(series: pd.Series, column_type):
    """
    StatisticsCalculator's statistics of one column as [(name, value), ...] in Python's
    order, or UNAVAILABLE.
    """
    if not enabled() or column_type is None or len(series) == 0:
        return UNAVAILABLE
    kernels = _kernels()
    if kernels is None or not hasattr(kernels, 'analysis_column_statistics'):
        return UNAVAILABLE
    try:
        column_type = ColumnType(column_type)
        nulls = _null_semantics(series)
        array = arrow_column(series)
        if nulls is None or array is None:
            return UNAVAILABLE
        pattern, python_flavor = None, False
        if column_type in PATTERN_CHECKED:
            from mage_ai.data_cleaner.column_types import (
                column_type_detector as detector,
            )

            pattern = PATTERN_CHECKED[column_type](detector)
            # find_syntax_errors matches emails as they are (Python's re on an object
            # column), phone numbers and zip codes after astype(str) (a str column).
            python_flavor = column_type == ColumnType.EMAIL and isinstance(
                series.dtype, np.dtype)
        result = kernels.analysis_column_statistics(
            _single_column_ipc(array),
            column_type.value,
            nulls[0],
            nulls[1],
            pattern,
            python_flavor,
        )
    except Exception:
        return UNAVAILABLE
    if result is None:
        return UNAVAILABLE
    return [
        (name, _counts(value) if name in DICT_STATISTICS else value)
        for name, value in json.loads(result)
    ]


def strip_text(series: pd.Series) -> Optional[pd.Series]:
    """
    clean_series' first step for a text column: ' ', "'" and '"' stripped from both ends,
    empty text null, as a str column (the type Python's apply and map make of it), by
    pyarrow's utf8_trim on the Arrow buffers. None for other columns.
    """
    if not enabled():
        return None
    array = arrow_column(series)
    if array is None or not pa.types.is_large_string(array.type):
        return None
    import pyarrow.compute as pc

    trimmed = pc.utf8_trim(array, characters=' \'"')
    trimmed = pc.if_else(pc.equal(trimmed, ''), pa.scalar(None, trimmed.type), trimmed)
    return pd.Series(trimmed, dtype='str', index=series.index, name=series.name)

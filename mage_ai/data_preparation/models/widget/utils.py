from __future__ import annotations

from mage_ai.shared.loaded import lazy_module
from mage_ai.shared.parsers import encode_complex

from .constants import VARIABLE_NAME_X, VARIABLE_NAME_Y, AggregationFunction

np = lazy_module('numpy')
pd = lazy_module('pandas')
pl = lazy_module('polars')


def clean_series(series, column_type=None, dropna=True):
    series_cleaned = series.map(
        lambda x: x if (not isinstance(x, str) or (len(x) > 0 and not x.isspace())) else np.nan,
    )
    if dropna:
        series_cleaned = series_cleaned.dropna()

    if column_type is float:
        series_cleaned = series_cleaned.astype(float)
    elif column_type is int:
        try:
            series_cleaned = series_cleaned.astype(float).astype(np.int64)
        except ValueError:
            series_cleaned = series_cleaned.astype(float)

    return series_cleaned


def convert_to_list(arr, limit=None):
    if type(arr) in [pd.Index, pd.RangeIndex, pd.Series]:
        return arr[:limit].tolist()
    elif type(arr) is pd.DataFrame:
        return arr[:limit].to_numpy().tolist()
    elif type(arr) is np.ndarray:
        return arr[:limit].tolist()
    elif type(arr) is list:
        return [convert_to_list(arr2) for arr2 in arr]

    return arr


def encode_values_in_list(arr):
    return [encode_complex(v) for v in arr]


def build_metric_name(metric):
    aggregation = metric['aggregation']
    column = metric['column']
    return f'{aggregation}({column})'


def calculate_metric_for_series(series, aggregation):
    series = clean_series(series)
    value = 0

    if len(series) == 0:
        return value

    if AggregationFunction.AVERAGE == aggregation:
        count = len(series)
        if count > 0:
            value = sum(series) / count
    elif AggregationFunction.COUNT == aggregation:
        value = len(series)
    elif AggregationFunction.COUNT_DISTINCT == aggregation:
        value = len(series.unique())
    elif AggregationFunction.MAX == aggregation:
        value = max(series)
    elif AggregationFunction.MEDIAN == aggregation:
        value = sorted(series)[int(len(series) / 2)]
    elif AggregationFunction.MIN == aggregation:
        value = min(series)
    elif AggregationFunction.MODE == aggregation:
        value = sorted(
            series.value_counts().items(),
            key=lambda t: t[1],
            reverse=True,
        )[0][0]
    elif AggregationFunction.SUM == aggregation:
        value = sum(series)

    return value


def calculate_metrics_for_group(metrics, group):
    values = {}

    for metric in metrics:
        aggregation = metric['aggregation']
        column = metric['column']
        series = group[column]

        values[build_metric_name(metric)] = calculate_metric_for_series(series, aggregation)

    return values


def build_x_y(df, group_by_columns, metrics):
    data = {}

    if isinstance(df, pl.LazyFrame):
        df = df.collect()
    if isinstance(df, pl.DataFrame):
        df = df.to_pandas()
    if not isinstance(df, pd.DataFrame):
        return data

    if not all([col in df.columns for col in group_by_columns]):
        return data

    # Iterating keeps the grouping columns in each group; GroupBy.apply drops them in
    # pandas 3, so a metric on a grouping column raised KeyError. Keys of a list of one
    # column are tuples, and groups.keys() will return tuples too.
    x_values = []
    metrics_per_group = []
    for key, group in df.groupby(group_by_columns):
        x_values.append(key[0] if len(group_by_columns) == 1 else key)
        metrics_per_group.append(calculate_metrics_for_group(metrics, group))
    data[VARIABLE_NAME_X] = x_values

    y_values = []
    for _idx, metric in enumerate(metrics):
        y_values.append([g[build_metric_name(metric)] for g in metrics_per_group])

    data[VARIABLE_NAME_Y] = y_values

    return data

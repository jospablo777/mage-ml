"""
The rows of a table's sample as JSON values, for the editor, the run page and the API.

pandas' to_json fails on some dtypes it cannot write (a Period column overflows its
recursion; other versions say "unsupported object type"), and that one failure made the
whole request fail: the block's output was not shown and the editor hid the block
(I-973). Here the columns pandas cannot write are shown as text, with missing values kept
missing; the other columns are written exactly as before.
"""
import json
from typing import Any, List

_OPTIONS = dict(orient='split', date_format='iso', date_unit='us')
_FAILURES = (OverflowError, ValueError, TypeError, NotImplementedError)


def sample_rows(frame) -> List[List[Any]]:
    """The rows of a pandas DataFrame (already cut to the sample) as JSON-ready lists."""
    try:
        return json.loads(frame.to_json(**_OPTIONS))['data']
    except _FAILURES:
        pass
    frame = frame.copy()
    # By position: column names may repeat.
    for position in range(frame.shape[1]):
        column = frame.iloc[:, position]
        try:
            column.to_frame().to_json(**_OPTIONS)
        except _FAILURES:
            frame.isetitem(position, _as_text(column))
    try:
        return json.loads(frame.to_json(**_OPTIONS))['data']
    except _FAILURES:
        return [[_text(value) for value in row] for row in frame.itertuples(index=False)]


def _as_text(column):
    return column.astype(object).map(_text)


def _text(value) -> Any:
    if value is None:
        return None
    try:
        import pandas as pd

        if pd.isna(value) is True:
            return None
    except (TypeError, ValueError):
        pass
    if isinstance(value, (bool, int, float, str)):
        return value
    return str(value)

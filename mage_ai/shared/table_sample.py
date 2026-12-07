"""
The rows of a table's sample as JSON values, for the editor, the run page and the API.

pandas' to_json fails on some dtypes it cannot write (a Period column overflows its
recursion; other versions say "unsupported object type"), and that one failure made the
whole request fail: the block's output was not shown and the editor hid the block
(I-973). Here the columns pandas cannot write are shown as text, with missing values kept
missing; the other columns are written exactly as before.

The browser reads numbers as doubles: an integer past 2**53 and a decimal with more than
about 16 digits came out rounded (an Int64 ID, a Decimal(38, 9) amount, an Int128). Those
values are sent as their exact text (browser_exact).
"""
import json
from decimal import Decimal
from typing import Any, List

# The largest integer a JavaScript number holds exactly.
MAX_SAFE_INTEGER = 2**53 - 1

_OPTIONS = dict(orient='split', date_format='iso', date_unit='us')
_FAILURES = (OverflowError, ValueError, TypeError, NotImplementedError)


def browser_exact(value: Any) -> Any:
    """A JSON value the browser reads without rounding: big integers and decimals as text."""
    if value is None or isinstance(value, (bool, float, str)):
        return value
    if isinstance(value, int):
        return value if -MAX_SAFE_INTEGER <= value <= MAX_SAFE_INTEGER else str(value)
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, list):
        return [browser_exact(item) for item in value]
    if isinstance(value, dict):
        return {key: browser_exact(item) for key, item in value.items()}
    return value


def sample_rows(frame) -> List[List[Any]]:
    """The rows of a pandas DataFrame (already cut to the sample) as JSON-ready lists."""
    return browser_exact(_sample_rows(_decimals_as_text(frame)))


def _decimals_as_text(frame):
    """pandas writes Decimal objects as floats; their exact text instead."""
    positions = [
        position for position in range(frame.shape[1])
        if frame.iloc[:, position].dtype == object
        and any(isinstance(v, Decimal) for v in frame.iloc[:, position])
    ]
    if not positions:
        return frame
    frame = frame.copy()
    for position in positions:
        frame.isetitem(position, frame.iloc[:, position].map(
            lambda v: str(v) if isinstance(v, Decimal) else v,
        ))
    return frame


def _sample_rows(frame) -> List[List[Any]]:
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

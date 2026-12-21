"""
What MageML's Python Singer programs wrote, recorded while they existed, for the connectors
that now run only on the engine (ADR-0050): the engine's output is compared with it, so the
parity those tests proved stays checked after the Python programs were removed.

A test asks `expected(fixture, key, compute)`: the recorded value for `key`, or, with
MAGE_RECORD_PYTHON=1, `compute()` run and recorded. The Python programs came back as the
opt-in fallback (mage-ml[singer-python]); with MAGE_CHECK_PYTHON_FALLBACK=1 each test also
runs `compute()` and checks the Python program still writes what was recorded: equal as JSON,
or as the test's `same(recorded, got)` compares.
"""
import hashlib
import json
import os
from pathlib import Path

FIXTURES = Path(__file__).parent / 'singer_expected'


def same_json(want, got) -> bool:
    """Equal as JSON: text holding JSON compared as what it holds, keys in any order, NaN
    equal to NaN."""
    import math

    def parsed(value):
        if isinstance(value, str) and value[:1] in '{[':
            try:
                return json.loads(value)
            except ValueError:
                return value
        return value

    want, got = parsed(want), parsed(got)
    if isinstance(want, dict) and isinstance(got, dict):
        return set(want) == set(got) and all(same_json(want[k], got[k]) for k in want)
    if isinstance(want, list) and isinstance(got, list):
        return len(want) == len(got) and all(same_json(a, b) for a, b in zip(want, got))
    if isinstance(want, float) and isinstance(got, float) and math.isnan(want):
        return math.isnan(got)
    return want == got


def expected(fixture: str, key: str, compute, same=None):
    path = FIXTURES / f'{fixture}.json'
    data = json.loads(path.read_text()) if path.exists() else {}
    if key not in data:
        if os.getenv('MAGE_RECORD_PYTHON') != '1':
            raise AssertionError(
                f'{fixture}.json has no recorded output for {key}: the Python program is '
                'gone, so a new case needs its expected output written by hand.'
            )
        # Through JSON, as it is read back: tuples become lists.
        data[key] = json.loads(json.dumps(compute(), default=str))
        FIXTURES.mkdir(exist_ok=True)
        path.write_text(json.dumps(data, indent=1, sort_keys=True, ensure_ascii=False) + '\n')
    elif os.getenv('MAGE_CHECK_PYTHON_FALLBACK') == '1' and compute is not None:
        got = json.loads(json.dumps(compute(), default=str))
        assert (same or same_json)(data[key], got), (
            f'The Python fallback wrote other output than recorded for {fixture} {key}: '
            f'{first_difference(data[key], got)}'
        )
    return data[key]


def first_difference(want, got, path='$') -> str:
    """Where two JSON values first differ, as a path and both values (text that holds JSON
    is compared as JSON)."""
    def parsed(value):
        if isinstance(value, str) and value[:1] in '{[':
            try:
                return json.loads(value)
            except ValueError:
                return value
        return value

    want, got = parsed(want), parsed(got)
    if isinstance(want, dict) and isinstance(got, dict):
        for key in sorted(set(want) | set(got), key=str):
            if key not in want or key not in got:
                return (f'{path}.{key}: recorded {want.get(key, "<none>")!r:.300}, '
                        f'Python {got.get(key, "<none>")!r:.300}')
            if want[key] != got[key]:
                return first_difference(want[key], got[key], f'{path}.{key}')
    if isinstance(want, list) and isinstance(got, list):
        for index, (a, b) in enumerate(zip(want, got)):
            if a != b:
                return first_difference(a, b, f'{path}[{index}]')
        if len(want) != len(got):
            return f'{path}: recorded {len(want)} items, Python {len(got)}'
    return (f'{path}: recorded ({type(want).__name__}) {want!r:.300}, '
            f'Python ({type(got).__name__}) {got!r:.300}')


def compact(rows: list, limit: int = 200):
    """Rows as themselves, or past `limit` their count and a SHA-256 of their sorted JSON."""
    if len(rows) <= limit:
        return rows
    text = json.dumps(sorted(json.dumps(r, sort_keys=True, default=str) for r in rows))
    return dict(count=len(rows), sha256=hashlib.sha256(text.encode()).hexdigest())


def canonical(line: str) -> str:
    """A JSON line with its keys sorted, numbers kept as their text (1.50 is not 1.5):
    lines compare whatever order a discovered catalog listed the columns in."""
    def number(text):
        return f'#number:{text}'

    return json.dumps(json.loads(line, parse_float=number, parse_int=number,
                                 parse_constant=number),
                      sort_keys=True, ensure_ascii=False)


def lines_digest(lines: list, limit: int = 200):
    """Canonical lines as themselves, or past `limit` their count and a SHA-256 of them in
    their order."""
    lines = [canonical(line) for line in lines]
    if len(lines) <= limit:
        return lines
    return dict(count=len(lines), sha256=hashlib.sha256('\n'.join(lines).encode()).hexdigest())


# The format the engine's discovery gives numeric and decimal columns (L-206); the Python
# sources wrote a plain number.
EXACT_NUMBER_FORMAT = 'decimal'


# The largest `bigint unsigned`, which the engine's discovery names as its maximum.
UNSIGNED_BIGINT_MAX = 2 ** 64 - 1


def without_intended_differences(value):
    """A catalog, schema or list of messages without the exact-number format and the scale
    beside it (`multipleOf`, L-230), and without a `bigint unsigned`'s maximum (L-296), to
    compare with what the Python sources wrote. They are the differences on purpose."""
    if isinstance(value, dict):
        exact = value.get('format') == EXACT_NUMBER_FORMAT
        return {
            k: without_intended_differences(v) for k, v in value.items()
            if not (k == 'format' and v == EXACT_NUMBER_FORMAT)
            and not (exact and k == 'multipleOf')
            and not (k == 'maximum' and v == UNSIGNED_BIGINT_MAX)
        }
    if isinstance(value, list):
        return [without_intended_differences(v) for v in value]
    return value

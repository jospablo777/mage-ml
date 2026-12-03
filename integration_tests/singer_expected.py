"""
What MageML's Python Singer programs wrote, recorded while they existed, for the connectors
that now run only on the engine (ADR-0050): the engine's output is compared with it, so the
parity those tests proved stays checked after the Python programs were removed.

A test asks `expected(fixture, key, compute)`: the recorded value for `key`, or, with
MAGE_RECORD_PYTHON=1 and the Python program still present, `compute()` run and recorded.
"""
import hashlib
import json
import os
from pathlib import Path

FIXTURES = Path(__file__).parent / 'singer_expected'


def expected(fixture: str, key: str, compute):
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
    return data[key]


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

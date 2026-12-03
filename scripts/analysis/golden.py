"""
Fixtures for the Rust kernels of the output analysis (rust/column_atlas/src/cleaner.rs),
written from what Python and pandas do:

- python_lower.txt: str.lower of each code point it changes, except where pyarrow (pandas
  str columns) lowercases differently.
- regex_matches.json: for each pattern of column_type_detector and a corpus of strings,
  whether pandas' str.match matches on a str column (pyarrow's RE2) and on an object
  column (Python's re).

Run from the repository root: python scripts/analysis/golden.py
"""
import json
import sys
import unicodedata
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc

from mage_ai.data_cleaner.column_types import column_type_detector as detector

OUT = Path('rust/column_atlas/tests/golden')
PATTERNS = [
    'REGEX_NUMBER', 'REGEX_INTEGER', 'REGEX_DATETIME', 'REGEX_EMAIL', 'REGEX_PHONE_NUMBER',
    'REGEX_ZIP_CODE', 'REGEX_LIST',
]
# The engines' lowercase differs on these (kept in sync with engines_differ in cleaner.rs).
LOWER_DIFFERS = [0x130, 0x3a3]


def corpus():
    pieces = [
        '', ' ', '0', '7', '12', '123', '1234', '12345', '123456', '-1', '- 1', '1.', '1.0',
        '1.00', '1.5', '.5', '1,000', '1,000.50', '1,00', '$1', '$ 1', '€5', '5€', '5 €', '¥3',
        '₹9', '£2', 'Rs 10', 'Rs10', 'CAD 5', '5 CAD', '5元', '50%', '50 %', '%', '١٢٣', '12\n',
        '12\v', '\t12', '12\x0c', ' 12', '1e5', 'nan', 'inf', '+1', '0x1f', '1_000',
        '2026-01-02', '26-1-2', '2026-01-02 03:04', '2026-01-02T03:04:05.123Z',
        '2026-01-02t3:4:5', '2026/01/02', '1/2/2026', '01-02-26 10:30', 'Jan 5, 2020',
        'January 5 2020', 'on Jan 5, 2020', 'Sept 5 2020', 'Dec  31,2020', '2026-01-02\n',
        'a@b.co', 'a.b+c#d@x-y.z.w', 'a@b', '@b.co', 'a b@c.d', 'a@b.c\n', 'ä@b.co',
        '555-123-4567', '(555) 123-4567', '+1 555 123 4567', '555.123.4567 x12',
        '5551234567', '55512345678', '+44 20 7946 0958', '123-4567', '12345-6789',
        '12345 6789', '1234-567', '[1, 2]', '(a, b)', '[]', '()', '[1,\n2]', '[x', 'x]',
        'hello', 'Zürich', '東京', '🚀', 'a\x1cb', '12 ', ' 12', "'12'",
        '12\n\n', 'a@b.co\n', 'a@b.co\n\n', '\u00a0\u00a012', '12\x1c', '\u0663\u0664',
        '555\u00a0123\u00a04567', '[1,\x1c2]',
    ]
    return pieces


def main():
    OUT.mkdir(parents=True, exist_ok=True)
    chars = [chr(i) for i in range(sys.maxunicode + 1) if not 0xD800 <= i <= 0xDFFF]
    arrow_lower = pc.utf8_lower(pa.array(chars)).to_pylist()
    differ = {
        ord(c) for c, low in zip(chars, arrow_lower) if low != c.lower() or len(c.lower()) != 1
    } | set(LOWER_DIFFERS)
    with open(OUT / 'python_lower.txt', 'w') as file:
        file.write(
            f'# Python {sys.version.split()[0]} (Unicode {unicodedata.unidata_version}) '
            'str.lower of each code point it changes, except where pyarrow differs: '
            'code point, lower (hex)\n'
        )
        for c in chars:
            if ord(c) not in differ and c.lower() != c:
                file.write(f'{ord(c):x} {ord(c.lower()):x}\n')
    print('lowercase differs on', ', '.join(f'U+{c:04X}' for c in sorted(differ)))

    strings = corpus()
    series = pd.Series(strings, dtype='str')
    matches = {
        name: [bool(v) for v in series.str.match(getattr(detector, name))]
        for name in PATTERNS
    }
    objects = pd.Series(strings, dtype=object)
    python_matches = {
        name: [bool(v) for v in objects.str.match(getattr(detector, name))]
        for name in PATTERNS
    }
    with open(OUT / 'regex_matches.json', 'w') as file:
        json.dump(
            dict(
                patterns={name: getattr(detector, name).pattern for name in PATTERNS},
                strings=strings,
                matches=matches,
                python_matches=python_matches,
            ),
            file,
            ensure_ascii=False,
            indent=1,
        )


if __name__ == '__main__':
    main()

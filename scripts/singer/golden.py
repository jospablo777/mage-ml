"""
Golden fixtures for the Rust Singer connectors (ADR-0050): what the Python Singer programs
do with values, column names, schemas and batches, recorded from the Python functions
themselves, so the Rust code is tested against them. The fixtures stay as the
specification once the Python programs are retired.

    uv run python scripts/singer/golden.py

Writes crates/singer/tests/golden/*.json and crates/singer/src/names/python_word.rs under
mage_ai/pipeline_services/service.
"""
import json
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
CRATE = ROOT / 'mage_ai' / 'pipeline_services' / 'service' / 'crates' / 'singer'
GOLDEN = CRATE / 'tests' / 'golden'

sys.path.insert(0, str(ROOT / 'mage_integrations'))

from mage_integrations.destinations.postgresql import (  # noqa: E402
    PostgreSQL,
)
from mage_integrations.destinations.postgresql.utils import (  # noqa: E402
    array_literal,
    convert_array,
)
from mage_integrations.destinations.sql.constants import (  # noqa: E402
    SQL_RESERVED_WORDS_SUBSET,
)
from mage_integrations.destinations.sql.utils import (  # noqa: E402
    build_create_table_command,
    clean_column_name,
    latest_by_key,
)

# Raw JSON values as Singer lines hold them: Python's str() of the decoded value is what a
# destination writes inside CAST('...'), json.dumps() what it writes for objects.
VALUES = [
    '0', '-0', '1', '-1', '42', '9007199254740993', '18446744073709551616',
    '-170141183460469231731687303715884105728', '123456789012345678901234567890',
    '1.0', '-1.0', '0.0', '-0.0', '1.5', '0.1', '0.30000000000000004', '1e5', '1E5',
    '1e15', '1e16', '1e17', '1.5e16', '123456789012345678.0', '1e-4', '1e-5', '0.0001',
    '0.00001', '1.25e-7', '5e-324', '1.7976931348623157e308', '2.5e+3', '100.0',
    '3.141592653589793', '1234567.125', '9999999999999999.0', '0.000123456',
    'true', 'false', 'null',
    '""', '"text"', '"it\'s"', '"Zürich 🚀"', '"line\\nbreak\\ttab"', '"\\u0000x"',
    '"quote \\" and \\\\ back"', '"\\ud83d\\ude80"',
    '[]', '[1, 2]', '[1, "a", null, true, 1.5]', '[[1, 2], [3]]', '{}',
    '{"a": 1, "b": [1, 2], "c": {"d": "Zürich"}}', '{"z": 1, "a": 2}',
    '{"n": 1e16, "m": 0.1, "big": 123456789012345678901234567890}',
    '[{"a": "it\'s"}]', '{"emoji": "🚀", "ctl": "\\u0001"}',
]

# Column names as sources name them.
NAMES = [
    'id', 'ID', 'Customer Name', 'order-id', 'a.b', 'select', 'Select', 'from', 'as',
    'limit', 'to', 'group', 'order', 'join', 'references', 'default', 'año', 'Größe',
    'naïve', 'x²', '数据', 'col$1', 'é', '_mage_created_at', '', ' ', 'a b\tc',
    'émoji🚀', 'Ⅻ', '٣', 'ǅ',
]

# Stream schemas as sources write them, with what PostgreSQL makes of each column.
SCHEMAS = {
    'common': {'properties': {
        'id': {'type': ['integer']},
        'name': {'type': ['null', 'string']},
        'price': {'type': ['null', 'number']},
        'active': {'type': ['null', 'boolean']},
        'created_at': {'type': ['null', 'string'], 'format': 'date-time'},
        'payload': {'type': ['null', 'object'], 'properties': {}},
        'uuid': {'type': ['null', 'string'], 'format': 'uuid'},
    }},
    'arrays': {'properties': {
        'tags': {'type': ['null', 'array'], 'items': {'type': ['null', 'string']}},
        'scores': {'type': ['null', 'array'], 'items': {'type': ['null', 'integer']}},
        'ratios': {'type': ['array'], 'items': {'type': 'number'}},
        'docs': {'type': ['null', 'array'], 'items': {'type': ['null', 'object']}},
        'times': {'type': ['null', 'array'], 'format': 'date-time',
                  'items': {'type': ['null', 'string']}},
        'untyped': {'type': ['null', 'array']},
        'matrix': {'type': ['null', 'array'],
                   'items': {'type': ['null', 'array'], 'items': {'type': ['integer']}}},
    }},
    'any_of': {'properties': {
        'when': {'anyOf': [{'type': 'string', 'format': 'date-time'}, {'type': 'null'}]},
        'amount': {'anyOf': [{'type': ['null', 'number']}]},
        'list': {'anyOf': [{'type': 'array', 'items': {'type': 'string'}},
                           {'type': 'null'}]},
        'single': {'type': 'string'},
    }},
    # Quirks kept as Python has them: items.items.type as a string adds its letters as
    # item types; an unknown type maps to the string type.
    'quirks': {'properties': {
        'nested': {'type': ['null', 'array'], 'items': {'items': {'type': 'integer'}}},
        'any_items': {'anyOf': [{'type': 'array', 'items': [{'type': 'boolean'}]},
                                {'type': 'null'}]},
        'odd': {'type': ['foo']},
        'array_only': {'type': 'array'},
        'number_first': {'type': ['number', 'integer']},
        'string_datetime_any': {'anyOf': [{'type': 'null'},
                                          {'type': 'string', 'format': 'date-time'}],
                                'type': ['null']},
    }},
    # Python fails on a column without a type (IndexError); Rust refuses it by name.
    'untyped_column': {'properties': {'id': {'type': ['integer']}, 'nothing': {}}},
    'names': {'properties': {
        'Select': {'type': ['string']},
        'Customer Name': {'type': ['null', 'string']},
        'order-id': {'type': ['integer']},
    }},
}


def word_ranges():
    """Code points Python's re treats as \\w in a str pattern, as inclusive ranges."""
    word = re.compile(r'\w')
    ranges = []
    start = None
    for code in range(sys.maxunicode + 2):
        is_word = code <= sys.maxunicode and bool(word.match(chr(code)))
        if is_word and start is None:
            start = code
        elif not is_word and start is not None:
            ranges.append((start, code - 1))
            start = None
    return ranges


def write_word_table():
    ranges = word_ranges()
    lines = [
        '//! Generated by scripts/singer/golden.py from Python '
        f'{sys.version_info.major}.{sys.version_info.minor} (Unicode '
        f'{__import__("unicodedata").unidata_version}): the code points Python\'s `re` matches',
        '//! with `\\w`, which Singer destinations keep in column names. Do not edit.',
        '',
        '/// Inclusive ranges, sorted.',
        f'pub(crate) const WORD: [(u32, u32); {len(ranges)}] = [',
    ]
    for start, end in ranges:
        lines.append(f'    (0x{start:X}, 0x{end:X}),')
    lines.append('];')
    lines.append('')
    words = sorted(SQL_RESERVED_WORDS_SUBSET)
    lines.append('/// `SQL_RESERVED_WORDS_SUBSET`: names a destination prefixes with `_`.')
    lines.append(f'pub(crate) const RESERVED: [&str; {len(words)}] = [')
    for w in words:
        lines.append(f'    "{w}",')
    lines.append('];')
    path = CRATE / 'src' / 'names' / 'python_word.rs'
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text('\n'.join(lines) + '\n')


def values():
    cases = []
    for raw in VALUES:
        decoded = json.loads(raw)
        cases.append(dict(json=raw, str=str(decoded), dumps=json.dumps(decoded, default=str)))
    return cases


def floats(count=3000):
    """Doubles from random bit patterns and round decimals, with Python's repr of each."""
    import random
    import struct

    rng = random.Random(50)
    cases = []
    while len(cases) < count:
        if len(cases) % 2:
            value = struct.unpack('<d', struct.pack('<Q', rng.getrandbits(64)))[0]
        else:
            value = round(rng.uniform(-1e6, 1e6), rng.randint(0, 9)) * 10 ** rng.randint(-12, 20)
        if value != value or value in (float('inf'), float('-inf')):
            continue
        cases.append([value.hex(), repr(value)])
    return cases


def names():
    return [
        dict(name=n, lower=lower, reserved=reserved,
             clean=clean_column_name(n, lower_case=lower, allow_reserved_words=reserved))
        for n in NAMES for lower in (True, False) for reserved in (False, True)
    ]


def postgres_types():
    destination = PostgreSQL(config=dict(schema='s', table='t'))
    out = {}
    for name, schema in SCHEMAS.items():
        try:
            mapping = destination.column_type_mapping(json.loads(json.dumps(schema)))
        except Exception as error:
            out[name] = dict(error=type(error).__name__)
            continue
        out[name] = {
            column: dict(type=m['type'], type_converted=m['type_converted'],
                         item_type=m['item_type'],
                         item_type_converted=m['item_type_converted'])
            for column, m in mapping.items()
        }
    return out


def postgres_ddl():
    destination = PostgreSQL(config=dict(schema='s', table='t'))
    destination.key_properties = {}
    cases = []
    for name, schema in SCHEMAS.items():
        if name == 'untyped_column':
            continue
        for unique in ([], [next(iter(schema['properties']))]):
            for keys in ([], [next(iter(schema['properties']))]):
                destination.key_properties = {'stream': keys}
                for lower in (True, False):
                    destination.config = dict(schema='s', table='t', lower_case=lower)
                    mapping = destination.column_type_mapping(json.loads(json.dumps(schema)))
                    ddl = build_create_table_command(
                        column_type_mapping=mapping,
                        columns=schema['properties'].keys(),
                        full_table_name=destination.full_table_name('My Schema', 'Tbl'),
                        if_not_exists=True,
                        unique_constraints=unique,
                        column_identifier='"',
                        key_properties=keys,
                        use_lowercase=lower,
                        allow_reserved_words=False,
                    )
                    cases.append(dict(schema=name, unique=unique, keys=keys, lower=lower,
                                      ddl=ddl))
    return cases


def postgres_arrays():
    cases = []
    for raw in ['[1, 2, 3]', '["a", "b,c", "d}e", "q\\"r", "back\\\\slash", null]',
                '[true, false]', '[1.5, 0.1, 1e16]', '[[1, 2], [3, 4]]', '[]',
                '[{"a": 1}, null, "x", {"b": "it\'s"}]', '["it\'s"]', '["Zürich"]']:
        value = json.loads(raw)
        for item in ('TEXT', 'BIGINT', 'JSONB', 'DOUBLE PRECISION', 'BOOLEAN'):
            if item == 'JSONB':
                expression = convert_array(value, dict(item_type_converted=item))
            else:
                expression = "'" + array_literal(value).replace("'", "''") + "'"
            cases.append(dict(json=raw, item_type_converted=item, expression=expression,
                              literal=array_literal(value)))
    return cases


# Records as sources send them, odd ones on purpose, through the destination's record
# preparation and insert building.
RECORDS = {
    'common': [
        dict(id=1, name='ana', price=2.5, active=True,
             created_at='2026-01-02T03:04:05.123456+00:00', payload={'a': [1, 2]},
             uuid='0f8fad5b-d9cb-469f-a165-70867728950e'),
        dict(id=123456789012345678901234567890, name=42, price=1e16, active='yes',
             payload='plain text', uuid=None),
        dict(id=0, name={'k': 'Zürich'}, price=0.1, active=False, payload=[1, 'two'],
             created_at='2026-01-02'),
        dict(id=3, name='it\'s "q" back\\slash\ttab\nline', payload=7),
        dict(id=4, name=[1, 2], payload=None, price=float('nan')),
        dict(id=5, name=True, payload={'emoji': '🚀', 'n': 1e16}),
        dict(id=6),
        dict(id=7, extra='not in schema', name=''),
        dict(id=8, name=-0.0, price=-1.5e-7, payload=False),
    ],
    'arrays': [
        dict(tags=['a', 'b,c', None], scores=[1, 2], ratios=[0.5, 1e16],
             docs=[{'a': 1}, None], times=['2026-01-01T00:00:00Z'], untyped=[1, 'x'],
             matrix=[[1, 2], [3, 4]]),
        dict(tags='["j", "k"]', scores='[3, 4]', docs=['{"b": 2}']),
        dict(tags="['p', 'q']", scores='(5, 6)', untyped='[True, None, 1.5]'),
        dict(tags=[], scores=None, docs=[], ratios=[]),
        dict(tags=["it's", 'q"r', 'back\\slash', 'Zürich']),
        dict(tags=[{'nested': 'dict'}, ['inner', 'list'], True, 2.5]),
    ],
}


def postgres_values():
    """Per record and column, what the PostgreSQL destination writes: a CAST's text and
    type, an array's text, a JSONB array's elements, or NULL."""
    from mage_integrations.destinations.postgresql.utils import convert_array as _ca  # noqa

    destination = PostgreSQL(config=dict(schema='s', table='t'))
    out = {}
    for name, records in RECORDS.items():
        schema = json.loads(json.dumps(SCHEMAS[name]))
        destination.schemas = {name: schema}
        destination.streams_override_settings  # noqa: B018
        mapping = destination.column_type_mapping(schema)
        columns = list(schema['properties'].keys())
        cases = []
        for record_in in records:
            raw = json.dumps(record_in)
            row = dict(record=json.loads(raw))
            try:
                record = destination._Destination__prepare_record(name, schema, row, {})
                cells = {}
                for column in columns:
                    insert_columns, values = build_insert_command_cells(
                        destination, mapping, column, record)
                    cells[column] = values
                cases.append(dict(json=raw, cells=cells))
            except Exception as error:
                cases.append(dict(json=raw, error=type(error).__name__))
        out[name] = cases
    return out


def build_insert_command_cells(destination, mapping, column, record):
    from mage_integrations.destinations.sql.utils import build_insert_command

    captured = {}

    def capture(value, column_type):
        captured['cast'] = (value, column_type)
        return 'CAPTURED'

    _, values = build_insert_command(
        column_type_mapping=mapping,
        columns=[column],
        records=[record],
        convert_array_func=destination.convert_array,
        convert_column_to_type_func=capture,
        string_parse_func=destination.string_parse_func,
        column_identifier='"',
        json_object_values=True,
        escape_json=True,
        stringify_values=False,
    )
    value = values[0][0]
    if value == 'NULL':
        return None, dict(kind='null')
    if value == 'CAPTURED':
        text, column_type = captured['cast']
        # build_insert_command doubled the quotes for the SQL literal.
        return None, dict(kind='cast', text=text.replace("''", "'"), type=column_type)
    if value.startswith('ARRAY['):
        return None, dict(kind='jsonb', expression=value)
    assert value.startswith("'") and value.endswith("'"), value
    return None, dict(kind='array', text=value[1:-1].replace("''", "'"))


def latest():
    cases = []
    batches = [
        ([dict(id=1, v='a'), dict(id=2, v='b'), dict(id=1, v='c')], ['id'], None),
        ([dict(id=1, v='a', _mage_deleted_at=None),
          dict(id=1, v=None, _mage_deleted_at='2026-01-01')], ['id'], '_mage_deleted_at'),
        ([dict(a=1, b=1, v=1), dict(a=1, b=2, v=2), dict(a=1, b=1, v=3)], ['a', 'b'], None),
        ([dict(id=1.0, v=1), dict(id=1, v=2)], ['id'], None),
        ([dict(id='1', v=1), dict(id=1, v=2)], ['id'], None),
        ([dict(id=None, v=1), dict(id=None, v=2)], ['id'], None),
        ([dict(id={'x': 1, 'y': 2}, v=1), dict(id={'y': 2, 'x': 1}, v=2)], ['id'], None),
        # A delete with no earlier record, a record after a delete, two deletes.
        ([dict(id=1, v=None, _mage_deleted_at='2026-01-01')], ['id'], '_mage_deleted_at'),
        ([dict(id=1, v=None, _mage_deleted_at='2026-01-01'),
          dict(id=1, v='back', _mage_deleted_at=None)], ['id'], '_mage_deleted_at'),
        ([dict(id=1, v='a', w='keep', _mage_deleted_at=None),
          dict(id=1, v=None, w=None, _mage_deleted_at='2026-01-01'),
          dict(id=1, v=None, _mage_deleted_at='2026-01-02')], ['id'], '_mage_deleted_at'),
        ([dict(id=2, v='x'), dict(id=1, v='y'), dict(id=2, v='z')], ['id'], None),
        ([dict(v='no key'), dict(v='no key either')], ['id'], None),
        ([dict(id=[1, 2], v=1), dict(id=[1, 2], v=2)], ['id'], None),
        ([dict(id=1, v=1)], [], None),
    ]
    for records, keys, deleted in batches:
        cases.append(dict(records=records, keys=keys, deleted=deleted,
                          latest=latest_by_key([dict(r) for r in records], keys, deleted)))
    return cases


LITERALS = [
    "['a', 'b']", '["a", "b"]', '(1, 2)', '(1,)', '(1)', '()', '[]', '[[]]', '[(), ()]',
    '[True, False, None]', '[-1, +2, -0, -0.0, 1_000, 0x1F, 0o17, 0b101, 0XAB]',
    '[1e3, .5, 1., 1E-2, 1_0.5, 1e1_0]', "{'k': [1, {'n': 'x'}]}", '{}', "{'a': 1, 'a': 2}",
    "['it\\'s']", "['tab\\there']", "['\\x41\\u00e9\\U0001F680']", "'a' 'b'",
    "['\\101\\0']", "['\\q']", '[1, 2,]', '  [ 1 , 2 ]  ', '[\n1,\n2\n]',
    '{1, 2}', "b'x'", '1j', '[1, 2', "'''x'''", 'name', '01', '00', '1__0', '[1 2]', '',
    "-'x'", '[true]', '[null]', '[NaN]', "{'a'}", '[1e]', '0x', '--1', '-(1)', '(1, 2',
    "['a\\\nb']", '9' * 40, '[1.5e400]', '[-0x10]', "{1: 'one', 2.5: 'x', True: 't'}",
    "[-True]", "['\\N{BULLET}']", "[r'raw\\n']", "[u'uni']", '[1_000_000.5e-3]',
]


def literals():
    """ast.literal_eval of each text: its JSON, or the error's name (sets, bytes and
    complex numbers count as errors: an array cannot hold them)."""
    import ast
    import warnings

    def plain(v):
        if isinstance(v, (list, tuple)):
            return [plain(x) for x in v]
        if isinstance(v, dict):
            return {str(k): plain(x) for k, x in v.items()}
        if isinstance(v, (set, frozenset, bytes, complex)):
            raise TypeError('unsupported')
        return v

    cases = []
    for text in LITERALS:
        try:
            with warnings.catch_warnings():
                # '\\q' is a case: Python warns about the escape, and keeps it.
                warnings.simplefilter('ignore', SyntaxWarning)
                value = ast.literal_eval(text)
            cases.append(dict(text=text, dumps=json.dumps(plain(value))))
        except Exception as error:
            cases.append(dict(text=text, error=type(error).__name__))
    return cases


def main():
    GOLDEN.mkdir(parents=True, exist_ok=True)
    write_word_table()
    fixtures = dict(
        schemas=SCHEMAS, values=values(), floats=floats(), names=names(),
        postgres_types=postgres_types(), postgres_ddl=postgres_ddl(),
        postgres_arrays=postgres_arrays(), latest_by_key=latest(),
        postgres_values=postgres_values(), literals=literals(),
    )
    for name, data in fixtures.items():
        # The floats are many: one compact line each.
        indent = None if name == 'floats' else 1
        text = json.dumps(data, indent=indent, ensure_ascii=False)
        if name == 'floats':
            text = text.replace('], [', '],\n[')
        (GOLDEN / f'{name}.json').write_text(text + '\n')
    print(f'Wrote {len(fixtures)} fixtures to {GOLDEN} and the word table.')


if __name__ == '__main__':
    main()

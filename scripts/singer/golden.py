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
    printable = []
    start = None
    for code in range(sys.maxunicode + 2):
        hidden = code <= sys.maxunicode and not chr(code).isprintable()
        if hidden and start is None:
            start = code
        elif not hidden and start is not None:
            printable.append((start, code - 1))
            start = None
    lines.append('')
    lines.append("/// Code points `str.isprintable()` is false for, which `repr()` escapes:")
    lines.append('/// inclusive ranges, sorted.')
    lines.append(f'pub(crate) static NOT_PRINTABLE: [(u32, u32); {len(printable)}] = [')
    for first, last in printable:
        lines.append(f'    (0x{first:X}, 0x{last:X}),')
    lines.append('];')
    from mage_integrations.destinations.mysql.constants import RESERVED_WORDS
    from mage_integrations.destinations.sql.constants import SQL_RESERVED_WORDS

    mysql_words = sorted(set(RESERVED_WORDS + SQL_RESERVED_WORDS))
    lines.append('')
    lines.append('/// The MySQL destination\'s `RESERVED_WORDS + SQL_RESERVED_WORDS`: names it '
                 'prefixes with `_`.')
    lines.append(f'pub(crate) static MYSQL_RESERVED: [&str; {len(mysql_words)}] = [')
    for w in mysql_words:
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
    from mage_integrations.destinations.postgresql import PostgreSQL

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
    from mage_integrations.destinations.postgresql import PostgreSQL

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
    from mage_integrations.destinations.postgresql.utils import (
        array_literal,
        convert_array,
    )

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
    from mage_integrations.destinations.postgresql import PostgreSQL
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


# Stream schemas with every draft 4 keyword the destinations' check reads, and records to
# judge, odd ones on purpose.
VALIDATION_SCHEMAS = {
    'columns': {'properties': {
        'i': {'type': ['null', 'integer']},
        'n': {'type': ['null', 'number'], 'minimum': 0, 'maximum': 10},
        'x': {'type': 'number', 'exclusiveMinimum': True, 'minimum': 0, 'multipleOf': 0.5},
        's': {'type': ['string'], 'minLength': 2, 'maxLength': 4, 'pattern': '^a'},
        'b': {'type': 'boolean'},
        'e': {'enum': [1, 'two', None, [1, 2], {'k': 1}]},
        'o': {'type': ['null', 'object'], 'properties': {'x': {'type': 'integer'}},
              'required': ['x']},
        'a': {'type': ['null', 'array'], 'items': {'type': 'integer'}, 'maxItems': 2},
        'so': {'type': 'string'},
    }},
    'combinators': {'properties': {
        'any': {'anyOf': [{'type': 'integer'}, {'type': 'string', 'maxLength': 1}]},
        'one': {'oneOf': [{'type': 'number'}, {'type': 'integer'}]},
        'all': {'allOf': [{'type': 'string'}, {'pattern': 'z$'}]},
        'not': {'not': {'type': 'string'}},
        'ref': {'$ref': '#/definitions/small'},
    }, 'definitions': {'small': {'type': 'integer', 'maximum': 3}}},
    'nested': {'properties': {
        'obj': {'type': 'string'},
        'deep': {'properties': {
            'p': {'type': 'integer'},
        }, 'patternProperties': {'^n_': {'type': 'number'}}, 'additionalProperties': False,
            'dependencies': {'p': ['q']}, 'minProperties': 1, 'maxProperties': 3},
        'pos': {'items': [{'type': 'integer'}, {'type': 'string'}],
                'additionalItems': False},
        'uniq': {'uniqueItems': True},
    }},
    'odd_types': {'properties': {
        'objectish': {'type': 'object'},
        'arr': {'type': 'array'},
    }},
    'unknown_type': {'properties': {'t': {'type': 'decimal'}}},
}

VALIDATION_RECORDS = {
    'columns': [
        {}, {'i': 1}, {'i': 1.0}, {'i': True}, {'i': 10 ** 30}, {'i': None}, {'i': '1'},
        {'n': 0}, {'n': -1}, {'n': 10}, {'n': 10.5}, {'n': True}, {'n': None}, {'n': 5.5},
        {'x': 0}, {'x': 0.5}, {'x': 0.75}, {'x': 2}, {'x': 1e300},
        {'s': 'a'}, {'s': 'ab'}, {'s': 'abcde'}, {'s': 'ba'}, {'s': 'aé🚀'},
        {'b': True}, {'b': 1}, {'b': 'true'},
        {'e': 1}, {'e': 1.0}, {'e': True}, {'e': 'two'}, {'e': None}, {'e': [1, 2]},
        {'e': [1.0, 2]}, {'e': {'k': 1}}, {'e': {'k': True}}, {'e': 3}, {'e': [2, 1]},
        {'o': {'y': 'no x'}}, {'o': [1]}, {'o': 'text'}, {'o': 1}, {'o': None},
        {'a': [1, 2, 3]}, {'a': ['x']}, {'a': 'not a list'}, {'a': 1}, {'a': None},
        {'so': 'x', 'extra': 1}, {'so': None}, {'so': 1},
    ],
    'combinators': [
        {'any': 1}, {'any': 'a'}, {'any': 'ab'}, {'any': 1.5},
        {'one': 1.5}, {'one': 1}, {'one': 'x'},
        {'all': 'baz'}, {'all': 'bar'}, {'all': 1},
        {'not': 1}, {'not': 'x'},
        {'ref': 3}, {'ref': 4}, {'ref': 'x'},
    ],
    'nested': [
        {'deep': {'p': 1, 'q': 2}}, {'deep': {'p': 1}}, {'deep': {'n_a': 1.5}},
        {'deep': {'n_a': 'x'}}, {'deep': {'other': 1}}, {'deep': {}},
        {'deep': {'n_a': 1, 'n_b': 2, 'n_c': 3, 'n_d': 4}}, {'deep': 'not a dict'},
        {'pos': [1, 'a']}, {'pos': [1, 'a', 3]}, {'pos': ['a', 1]}, {'pos': [1]},
        {'uniq': [1, 2]}, {'uniq': [1, 1.0]}, {'uniq': [1, True]}, {'uniq': [[1], [1]]},
        {'uniq': [{'a': 1}, {'a': 1}]}, {'uniq': ['1', 1]},
    ],
    'odd_types': [
        {'objectish': {}}, {'objectish': []}, {'objectish': 'x'},
        {'arr': []}, {'arr': {}}, {'arr': 'x'},
    ],
    'unknown_type': [{'t': 1}],
}


def validation():
    from mage_integrations.destinations.base import build_record_validator

    cases = []
    for name, records in VALIDATION_RECORDS.items():
        schema = json.loads(json.dumps(VALIDATION_SCHEMAS[name]))
        try:
            validate = build_record_validator(schema)
        except Exception:
            cases.append(dict(schema=name, compile_error=True))
            continue
        for record in records:
            raw = json.dumps(record)
            try:
                validate(json.loads(raw))
                cases.append(dict(schema=name, record=raw, ok=True, error=None))
            except Exception as error:
                cases.append(dict(schema=name, record=raw, ok=False, error=str(error)))
    return cases


def _schema_line(stream, properties, **extra):
    return json.dumps(dict(type='SCHEMA', stream=stream, schema=dict(properties=properties),
                           replication_method='FULL_TABLE', key_properties=['id'], **extra))


def _record(stream, **record):
    return json.dumps(dict(type='RECORD', stream=stream, record=record))


def _state(bookmarks, **extra):
    return json.dumps(dict(type='STATE', value=dict(bookmarks=bookmarks), **extra))


ID_NAME = {'id': {'type': ['integer']}, 'name': {'type': ['null', 'string']}}

# Inputs for the destination's line handling: (lines, maximum_batch_size_mb, config, catalog).
DRIVER_SCENARIOS = {
    'basic': ([
        _schema_line('s1', ID_NAME), _record('s1', id=1, name='a'), _record('s1', id=2),
        _record('s1', id=3, name='c'), _state({'s1': {'id': 3}}), _record('s1', id=4),
        _state({'s1': {'id': 4}}),
    ], 100, {}, None),
    'small_batches': ([_schema_line('s1', ID_NAME)] + [
        line for i in range(10) for line in (
            [_record('s1', id=i, name='x' * 20)]
            + ([_state({'s1': {'id': i}})] if i % 3 == 2 else [])
        )
    ], 0.0002, {}, None),
    'noise': ([
        'not json', '', '   ', json.dumps(dict(level='INFO', message='hello', tags={'a': 1})),
        json.dumps(dict(type='LOG', message='ignored')), _schema_line('s1', ID_NAME),
        json.dumps(dict(type='ACTIVATE_VERSION', stream='s1', version=7)), '0', '[]', '{}',
        '""', 'null', 'false', _record('s1', id=1), _state({'s1': {'id': 1}}),
    ], 100, {}, None),
    'state_only': ([_schema_line('s1', ID_NAME), _state({'s1': {'id': 9}})], 100, {}, None),
    'record_before_schema': ([
        _schema_line('ok', ID_NAME), _record('ok', id=1), _record('late', id=2),
        _state({'ok': {'id': 1}}), _state({'late': {'id': 2}}),
    ], 100, {}, None),
    'two_streams': ([
        _schema_line('a', ID_NAME), _schema_line('b', ID_NAME), _record('a', id=1),
        _record('b', id=2), _record('a', id=3), _state({'a': {'id': 3}, 'b': {'id': 2}}),
    ], 100, {}, None),
    'currently_syncing': ([
        _schema_line('a', ID_NAME), _record('a', id=1),
        _state({'a': {'id': 1}}, currently_syncing='a'),
        json.dumps(dict(type='STATE', value=dict(current_stream='a'))),
    ], 100, {}, None),
    'unknown_type': ([_schema_line('a', ID_NAME), json.dumps(dict(type='WHAT', stream='a'))],
                     100, {}, None),
    'validation': ([
        _schema_line('v', ID_NAME, disable_column_type_check=False), _record('v', id=1),
        _record('v', id='not an integer'), _state({'v': {'id': 1}}),
    ], 100, {}, None),
    'validation_off': ([
        _schema_line('v', ID_NAME), _record('v', id='text is fine'), _state({'v': {'id': 1}}),
    ], 100, {}, None),
    'catalog': ([
        _schema_line('c', {'other': {'type': ['string']}}), _record('c', id=1, extra='gone'),
        _state({'c': {'id': 1}}),
    ], 100, {}, {'streams': [dict(tap_stream_id='c', schema=dict(properties=ID_NAME),
                                    replication_method='INCREMENTAL', key_properties=['id'],
                                    unique_constraints=['id'])]}),
    'overrides': ([_schema_line('o', ID_NAME), _record('o', id=1, name='n')], 100,
                  {'_streams': {'columns': {'tenant': 'acme'}, 'partition_keys': ['tenant']}},
                  None),
    'schema_change': ([
        _schema_line('s', ID_NAME), _record('s', id=1),
        _schema_line('s', dict(ID_NAME, extra={'type': ['null', 'string']})),
        _record('s', id=2, extra='e'),
    ], 100, {}, None),
    'missing_type': (['{"stream": "s", "record": {}}'], 100, {}, None),
    'list_row': (['[1]'], 100, {}, None),
    'state_names_unknown_stream': ([
        _schema_line('a', ID_NAME), _record('a', id=1), _state({'a': {'id': 1}, 'zz': {'x': 1}}),
    ], 100, {}, None),
    'merged_states': ([
        _schema_line('a', ID_NAME), _record('a', id=1), _state({'a': {'id': 1, 'k': 'x'}}),
        _record('a', id=2), _state({'a': {'id': 2}}), _state({'a': 5}),
        _state({'a': {'z': 1}}),
    ], 100, {}, None),
    'no_replication_method': ([
        json.dumps(dict(type='SCHEMA', stream='s', schema=dict(properties=ID_NAME))),
        _record('s', id=1),
    ], 100, {}, None),
}


def driver():
    """What the destination's `_process` hands its writer for each scenario: per write the
    batch number, stream and prepared records; the states written; the error, if any."""
    import tempfile

    from mage_integrations.destinations.base import Destination as Base

    class Capture(Base):
        def test_connection(self):
            pass

        def export_batch_data(self, record_data, stream, tags=None):
            # The SQL destinations check the method before they write (build_query_strings).
            if self.replication_methods.get(stream) not in (
                    'FULL_TABLE', 'INCREMENTAL', 'LOG_BASED'):
                raise Exception(f'Replication method {self.replication_methods.get(stream)} '
                                'not supported.')
            self.writes.append(dict(batch=tags.get('batch'), stream=stream,
                                    records=[r['record'] for r in record_data]))

        def _emit_state(self, state):
            self.states.append(state)

    out = {}
    for name, (lines, megabytes, config, catalog) in DRIVER_SCENARIOS.items():
        with tempfile.NamedTemporaryFile('w', suffix='.jsonl', delete=False) as f:
            f.write('\n'.join(lines) + '\n')
            path = f.name
        destination = Capture(
            batch_processing=True, catalog=catalog,
            config=dict(config, maximum_batch_size_mb=megabytes), input_file_path=path,
        )
        destination.writes, destination.states = [], []
        for attribute in ('bookmark_properties', 'disable_column_type_check', 'key_properties',
                          'partition_keys', 'replication_methods', 'schemas',
                          'unique_conflict_methods', 'unique_constraints', 'validators',
                          'versions'):
            setattr(destination, attribute, {})
        error = None
        # The destination logs every step; the fixture keeps what it writes.
        destination.logger.logger = None
        destination.logger.verbose = 0
        try:
            destination._process(None)
        except Exception as err:
            error = f'{type(err).__name__}: {err}'
        out[name] = dict(lines=lines, maximum_batch_size_mb=megabytes, config=config,
                         catalog=catalog, writes=destination.writes,
                         states=destination.states, error=error)
    return out


# PostgreSQL's text output of values, by type OID, as the Python source reads them: psycopg2
# casts each by its column's type, and the source writes the record with simplejson
# (encode_complex, ignore_nan, use_decimal).
PG_TEXT_CASES = [
    (20, '9223372036854775807'), (20, '-9223372036854775808'), (21, '-32768'), (23, '0'),
    (26, '4294967295'),
    (1700, '1.50'), (1700, '-0.000'), (1700, '0'), (1700, 'NaN'), (1700, 'Infinity'),
    (1700, '-Infinity'), (1700, '123456789012345678901234567890.123456789'),
    (1700, '1000000'), (1700, '0.000001'), (1700, '0.0000001'), (1700, '-0.0000000001'),
    (1700, '0.00000010'), (1700, '0.0000000'), (1700, '0.0000010'), (1700, '-0.000001'),
    (1700, '12.0000000'), (1700, '0.00000000000000000001234'),
    (700, '0.1'), (700, '3.4028235e+38'), (700, '1.17549435e-38'), (700, 'NaN'),
    (701, '1e+16'), (701, '1.5'), (701, '-0'), (701, 'NaN'), (701, 'Infinity'),
    (701, '-Infinity'), (701, '0.30000000000000004'), (701, '5e-324'), (701, '100'),
    (16, 't'), (16, 'f'),
    (1082, '2026-01-02'), (1082, 'infinity'), (1082, '-infinity'), (1082, '0001-01-01'),
    (1082, '9999-12-31'), (1082, '0044-03-15 BC'), (1082, '10000-01-01'),
    (1114, '2026-01-02 03:04:05'), (1114, '2026-01-02 03:04:05.5'),
    (1114, '2026-01-02 03:04:05.123456'), (1114, '2026-01-02 03:04:05.000001'),
    (1114, 'infinity'), (1114, '-infinity'), (1114, '0044-03-15 03:04:05 BC'),
    (1184, '2026-01-02 03:04:05+00'), (1184, '2026-01-02 03:04:05.123+05:30'),
    (1184, '2026-01-02 03:04:05-08'), (1184, '1900-01-01 00:00:00+00:01:15'),
    (1184, '1900-01-01 00:00:00-00:01:15'), (1184, 'infinity'), (1184, '-infinity'),
    (1083, '03:04:05'), (1083, '03:04:05.25'), (1083, '24:00:00'), (1083, '00:00:00.000001'),
    (1266, '03:04:05+02'), (1266, '03:04:05.5+00:01:15'), (1266, '03:04:05-05:30'),
    (1266, '24:00:00+00'),
    (1186, '1 year 2 mons 3 days 04:05:06.5'), (1186, '-00:00:01'), (1186, '3 mons'),
    (1186, '-1 days +02:00:00'), (1186, '1 day -00:00:01'), (1186, '00:00:00'),
    (1186, '-178000000 years'), (1186, '2 years'), (1186, '-3 days'),
    (1186, '1 day 00:00:00.000001'), (1186, '-1 mons -2 days -03:04:05.6'),
    (1186, '100:00:00'), (1186, '-100:00:00.5'),
    (17, '\\x00ff'), (17, '\\x'), (17, '\\xdeadbeef'),
    (2950, '0f8fad5b-d9cb-469f-a165-70867728950e'),
    (114, '{"a": 1.0, "b": [1, "zü"]}'), (114, '"text"'), (114, '[1, 2.50, null]'),
    (114, '123456789012345678901234567890'),
    (3802, '{"big": 123456789012345678901234567890, "f": 1.10, "e": 1e2}'),
    (3802, '{"emoji": "🚀", "ctl": "\\u0001"}'), (3802, 'null'), (3802, '{}'),
    (18, 'x'), (19, 'name'), (25, 'it\'s "q" back\\slash\ttab\nline'), (1042, 'ab   '),
    (1043, '{ escaped \\ }'), (1043, 'Zürich 🚀'), (705, 'anything'),
    (1560, '101'), (142, '<a>1</a>'), (600, '(1,2)'), (869, '192.168.0.1/32'),
    (790, '$1.00'), (3614, "'a':1 'b':2"),
    (1007, '{1,2,NULL}'), (1007, '{}'), (1007, '{{1,2},{3,4}}'), (1005, '{1,NULL,3}'),
    (1016, '{9223372036854775807}'), (1021, '{0.1,NaN}'), (1022, '{1e+16,-Infinity}'),
    (1231, '{1.50,NaN}'), (1000, '{t,f,NULL}'),
    (1009, '{"a b","c,d",NULL,"q\\"r"}'), (1009, '{NULL,"NULL",""}'),
    (1009, '{"back\\\\slash","{braces}"}'), (1015, '{{1,2},{3,4}}'),
    (1014, '{"ab  ",c}'), (1009, '{Zürich}'),
    (1182, '{2026-01-01,2026-12-31}'), (1182, '{2026-01-01,infinity}'),
    (1115, '{"2026-01-02 03:04:05","2026-01-02 03:04:05.5"}'),
    (1115, '{"2026-01-02 03:04:05",infinity}'),
    (1185, '{"2026-01-02 03:04:05+00"}'), (1183, '{03:04:05,24:00:00}'),
    (1270, '{03:04:05+02}'), (1187, '{"1 day",-00:00:01}'),
    (1001, '{"\\\\x00ff",NULL}'), (2951, '{0f8fad5b-d9cb-469f-a165-70867728950e,NULL}'),
    (199, '{"{\\"a\\": 1}",NULL}'), (3807, '{"{\\"a\\": 1}",NULL,"[1, 2]"}'),
    (1041, '{192.168.0.1,10.0.0.0/8}'), (651, '{10.0.0.0/8}'), (1040, '{08:00:2b:01:02:03}'),
    (1028, '{1,2}'), (1006, '{1,2}'),
    (3904, '[1,5)'), (3912, '[2026-01-01,2026-02-01)'), (3905, '{"[1,5)",empty}'),
    (1027, '{"(1,2)"}'),
]


def postgres_text_values():
    """
    Each case's value as the Python source writes it, or its error; and the OIDs psycopg2
    has a caster for, with the caster's name. Array casters need a cursor: this reads
    MAGE_SINGER_GOLDEN_PG (a libpq connection string) and keeps the fixture as it is
    without it.
    """
    import os

    dsn = os.getenv('MAGE_SINGER_GOLDEN_PG')
    if not dsn:
        return None
    import psycopg2
    import psycopg2.extras
    from psycopg2.extensions import string_types
    from singer.messages import RecordMessage

    from mage_integrations.sources.messages import format_message

    psycopg2.extras.register_uuid()
    connection = psycopg2.connect(dsn)
    cursor = connection.cursor()
    casters = {str(oid): caster.name for oid, caster in sorted(string_types.items())}
    cases = []
    for oid, text in PG_TEXT_CASES:
        caster = string_types.get(oid)
        try:
            value = caster(text, cursor) if caster else text
            line = format_message(RecordMessage(stream='s', record={'v': value}))
            cases.append(dict(oid=oid, text=text, json=json.loads(line)['record']['v'],
                              line=line))
        except Exception as error:
            cases.append(dict(oid=oid, text=text, error=type(error).__name__))
    connection.close()
    return dict(casters=casters, cases=cases)


def _entry(stream, properties, selected=None, **extra):
    """A catalog entry: every column selected unless `selected` names some."""
    metadata = [dict(breadcrumb=[], metadata=dict(selected=extra.pop('stream_selected', True)))]
    for column in (selected if selected is not None else list(properties)):
        metadata.append(dict(breadcrumb=['properties', column], metadata=dict(selected=True)))
    for column in properties:
        if selected is not None and column not in selected:
            metadata.append(dict(breadcrumb=['properties', column],
                                 metadata=dict(selected=False)))
    return dict(tap_stream_id=stream, stream=stream, schema=dict(properties=properties,
                type='object'), metadata=metadata, **extra)


ORDERS = {
    'id': {'type': ['integer']},
    'customer': {'type': ['null', 'string']},
    'amount': {'type': ['null', 'number']},
    'paid': {'type': ['null', 'boolean']},
    'updated_at': {'type': ['null', 'string'], 'format': 'date-time'},
    'payload': {'type': ['null', 'object'], 'properties': {}},
}

# Source scenarios: (catalog streams, state, query, selected_streams, config extras).
SOURCE_SCENARIOS = {
    'full_table_some_columns': ([_entry(
        'orders', ORDERS, selected=['amount', 'id', 'customer'],
        replication_method='FULL_TABLE', key_properties=['id'], unique_constraints=['id'],
        unique_conflict_method='UPDATE')], None, {}, None),
    'incremental_with_bookmark': ([_entry(
        'orders', ORDERS, replication_method='INCREMENTAL', replication_key='updated_at',
        key_properties=['id'])],
        {'bookmarks': {'orders': {'updated_at': '2026-01-02T03:04:05+00:00'}}}, {}, None),
    'incremental_bookmark_is_unique': ([_entry(
        'orders', ORDERS, replication_method='INCREMENTAL', bookmark_properties=['id'],
        key_properties=['id'], unique_constraints=['id'])],
        {'bookmarks': {'orders': {'id': 41}}}, {}, None),
    'incremental_operator': ([_entry(
        'orders', ORDERS, replication_method='INCREMENTAL', bookmark_properties=['amount'],
        bookmark_property_operators={'amount': 'GREATER_THAN'}, key_properties=['id'])],
        {'bookmarks': {'orders': {'amount': 1e16}}}, {}, None),
    'incremental_without_state': ([_entry(
        'orders', ORDERS, replication_method='INCREMENTAL', replication_key='updated_at',
        key_properties=['id'])], None, {}, None),
    'no_keys': ([_entry('orders', ORDERS, replication_method='FULL_TABLE',
                        key_properties=[])], None, {}, None),
    'batch_and_filter': ([_entry('orders', ORDERS, replication_method='FULL_TABLE',
                                 key_properties=['id'])], None,
                         {'_offset': 100, '_limit': 50, 'customer': "o'brien", 'nope': 1},
                         None),
    'schema_normalized': ([_entry('odd', {
        'id': {'type': ['integer'], 'description': 'the key', 'minimum': 0},
        'tags': {'type': ['null', 'array'], 'items': {'type': ['string'], 'enum': ['a']},
                 'required': ['x']},
        'when': {'anyOf': [{'type': 'string', 'format': 'date-time'}, {'type': 'null'}]},
    }, replication_method='FULL_TABLE', key_properties=['id'],
        disable_column_type_check=False, partition_keys=['id'])], None, {}, None),
    'selection_and_order': ([
        _entry('a', ORDERS, replication_method='FULL_TABLE', key_properties=['id']),
        _entry('b', ORDERS, replication_method='FULL_TABLE', key_properties=['id'],
               stream_selected=False),
        _entry('c', ORDERS, replication_method='FULL_TABLE', key_properties=['id']),
    ], {'currently_syncing': 'c'}, {}, None),
    'selected_streams_filter': ([
        _entry('a', ORDERS, replication_method='FULL_TABLE', key_properties=['id']),
        _entry('c', ORDERS, replication_method='FULL_TABLE', key_properties=['id']),
    ], None, {}, ['c']),
    'odd_names': ([_entry('Order Items', {
        'ID': {'type': ['integer']}, 'select': {'type': ['null', 'string']},
        'Größe': {'type': ['null', 'number']},
    }, replication_method='INCREMENTAL', replication_key='select', key_properties=['ID'])],
        {'bookmarks': {'Order Items': {'select': "it's"}}}, {}, None),
    'bad_operator': ([_entry(
        'orders', ORDERS, replication_method='INCREMENTAL', bookmark_properties=['amount'],
        bookmark_property_operators={'amount': 'greater_than'}, key_properties=['id'])],
        {'bookmarks': {'orders': {'amount': 3}}}, {}, None),
    'uuid_and_bool_bookmarks': ([_entry('orders', dict(ORDERS, key={'type': ['string'],
                                        'format': 'uuid'}),
        replication_method='INCREMENTAL', bookmark_properties=['key', 'paid'],
        key_properties=['key'])],
        {'bookmarks': {'orders': {'key': '0f8fad5b-d9cb-469f-a165-70867728950e', 'paid': True,
                                  'id': 5}}}, {'paid': False}, None),
    'not_selected_at_all': ([_entry('orders', ORDERS, replication_method='FULL_TABLE',
                                    key_properties=['id'], stream_selected=False)],
                            None, {}, None),
    'missing_key_properties': ([_entry('orders', ORDERS, replication_method='FULL_TABLE',
                                       key_properties=None)], None, {}, None),
}


def source_plans(source_class=None, config=None):
    """
    What the PostgreSQL source writes and asks for in each scenario, without a database:
    its lines (SCHEMA, STATE) and the query of its first page, with LIMIT and OFFSET apart.
    """
    import contextlib
    import io

    from mage_integrations.sources.catalog import Catalog
    from mage_integrations.sources.postgresql import PostgreSQL

    Source = source_class or PostgreSQL
    config = config or dict(database='db', host='h', password='p', port=5432, username='u',
                            schema='shop')

    out = {}
    for name, (streams, state, query, selected) in SOURCE_SCENARIOS.items():
        catalog = dict(streams=json.loads(json.dumps(streams)))
        queries = []

        class Recorder:
            def __init__(self, seen):
                self.seen = seen

            def load(self, sql):
                self.seen.append(sql)
                return []

        source = Source(
            catalog=Catalog.from_dict(json.loads(json.dumps(catalog))),
            config=dict(config),
            query=dict(query), selected_streams=selected, state=state, verbose=0,
        )
        recorder = Recorder(queries)
        source.build_connection = lambda *a, recorder=recorder, **k: recorder
        buffer = io.StringIO()
        error = None
        with contextlib.redirect_stdout(buffer):
            try:
                source.process()
            except Exception as err:
                error = f'{type(err).__name__}: {err}'
        lines = [line for line in buffer.getvalue().splitlines() if line.strip()]
        out[name] = dict(catalog=catalog, state=state, query=query, selected=selected,
                         lines=lines, queries=queries, error=error)
    return out


MYSQL_TABLE = """
CREATE TABLE golden (
  ti tinyint, tib tinyint(1), tu tinyint unsigned, si smallint, mi mediumint, i int,
  iu int unsigned, bi bigint, bu bigint unsigned, d decimal(10,2), dz decimal(30,10),
  dbig decimal(65,30), f float, db double, b1 bit(1), b9 bit(9), b64 bit(64), y year,
  dt date, dtm datetime, dtm6 datetime(6), ts timestamp(3) NULL, tm time, tm6 time(6),
  ch char(5), vc varchar(40), tx text, bn binary(4), vb varbinary(10), bl blob,
  en enum('a','b'), st set('x','y','z'), js json, vbin varchar(10) COLLATE utf8mb4_bin,
  st2 set('z','a'), dbad datetime, dleap date
)"""

MYSQL_ROWS = [
    "(-128, 1, 255, -32768, -8388608, -2147483648, 4294967295, -9223372036854775808, "
    "18446744073709551615, -12.50, 0.0000001000, 1.000000000000000000000000000001, "
    "3.4e38, 1e16, b'1', b'100000001', b'1111111111111111111111111111111111111111111111111111"
    "111111111111', 2155, '9999-12-31', '1000-01-01 00:00:00', "
    "'2026-01-02 03:04:05.000001', '2038-01-19 03:14:07.999', '-838:59:59', "
    "'838:59:59.999999', 'ab', 'Zürich 🚀', 'it''s \\\\ tab\\t nl\\n', x'00ff1000', "
    "x'c3a9', x'e29c93', 'b', 'z,x,y', "
    "'{\"b\": 1.10, \"a\": [1, \"z\"], \"big\": 123456789012345678901234567890, "
    "\"u\": \"\\\\u00fc\"}', 'Bin', 'a,z', '2026-02-30 10:00:00', '2024-02-29')",
    "(0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0.1, 0.30000000000000004, b'0', b'0', b'0', 1901, "
    "'0000-00-00', '0000-00-00 00:00:00', '2026-01-02 00:00:00', NULL, '00:00:00', "
    "'-00:00:00.000001', '', '', '', x'61626364', x'', x'ff', 'a', '', 'null', '', '', "
    "'2023-02-29 00:00:00', '2023-02-29')",
    "(NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, -1.5e-7, -0.0, "
    "NULL, NULL, NULL, 0, '2026-00-00', '2026-02-28 23:59:59', NULL, "
    "'1970-01-01 00:00:01', '-01:02:03.5', '12:00:00.5', NULL, NULL, NULL, NULL, NULL, NULL, "
    "NULL, 'x', '[1, 2.5, \"t\", {\"k\": null}]', NULL, NULL, NULL, NULL)",
]


def mysql_values():
    """
    MySQL's text-protocol bytes of odd values by column type, and what the Python source
    writes for each (or its error). Reads MAGE_SINGER_GOLDEN_MYSQL (host:port:user:password);
    keeps the fixture as it is without it.
    """
    import os

    spec = os.getenv('MAGE_SINGER_GOLDEN_MYSQL')
    if not spec:
        return None
    from mysql.connector import FieldType, connect
    from singer.messages import RecordMessage

    from mage_integrations.sources.messages import format_message

    host, port, user, password = spec.split(':')
    connection = connect(host=host, port=int(port), user=user, password=password,
                         time_zone='+00:00')
    cursor = connection.cursor()
    cursor.execute("SET SESSION sql_mode = 'ALLOW_INVALID_DATES'")
    cursor.execute('CREATE DATABASE IF NOT EXISTS singer_golden')
    cursor.execute('USE singer_golden')
    cursor.execute('DROP TABLE IF EXISTS golden')
    cursor.execute(MYSQL_TABLE)
    for row in MYSQL_ROWS:
        cursor.execute(f'INSERT INTO golden VALUES {row}')
    connection.commit()
    raw_cursor = connection.cursor(raw=True)
    raw_cursor.execute('SELECT * FROM golden')
    raw_rows = raw_cursor.fetchall()
    description = raw_cursor.description
    cursor.execute('SELECT * FROM golden')
    rows = cursor.fetchall()
    cells = []
    for raw_row, row in zip(raw_rows, rows):
        for index, column in enumerate(description):
            value = row[index]
            raw = raw_row[index]
            cell = dict(column=column[0], type=column[1], type_name=FieldType.get_info(column[1]),
                        flags=column[7], binary=isinstance(value, (bytes, bytearray)),
                        raw=None if raw is None else bytes(raw).hex())
            try:
                line = format_message(RecordMessage(stream='s', record={'v': value}))
                cell['value'] = line[len('{"type": "RECORD", "stream": "s", "record": {"v": '):-2]
            except Exception as error:
                cell['error'] = type(error).__name__
            cells.append(cell)
    cursor.execute('DROP DATABASE singer_golden')
    connection.close()
    return cells


def _mysql_destination(**config):
    from mage_integrations.destinations.mysql import MySQL

    destination = MySQL(config=dict(database='db', table='t', **config))
    destination.key_properties = {}
    return destination


def mysql_names():
    from mage_integrations.destinations.mysql.utils import (
        clean_column_name as mysql_clean,
    )

    return [dict(name=name, lower=lower, clean=mysql_clean(name, lower_case=lower))
            for name in NAMES for lower in (True, False)]


# Columns with the settings the MySQL DDL reads (minimum, keys).
MYSQL_SCHEMAS = dict(SCHEMAS, unsigned={'properties': {
    'u': {'type': ['integer'], 'minimum': 0},
    'n': {'type': ['null', 'integer'], 'minimum': -5},
    'flag': {'type': 'boolean'},
    'odd_type_string': {'type': 'string'},
}})


def mysql_ddl():
    """The MySQL destination's CREATE TABLE and ALTER TABLE for each schema, with and
    without keys and unique columns, in both cases."""
    cases = []
    for name, schema in MYSQL_SCHEMAS.items():
        if name == 'untyped_column':
            continue
        first = next(iter(schema['properties']))
        for unique in ([], [first]):
            for keys in ([], [first]):
                for lower in (True, False):
                    destination = _mysql_destination(lower_case=lower)
                    destination.key_properties = {'stream': keys}
                    copy = json.loads(json.dumps(schema))
                    create = destination.build_create_table_commands(
                        schema=copy, schema_name=None, stream='stream', table_name='Tbl',
                        database_name='db', unique_constraints=unique)[0]
                    from mage_integrations.destinations.mysql.utils import (
                        build_alter_table_command,
                        convert_column_type,
                    )
                    from mage_integrations.destinations.sql.utils import (
                        column_type_mapping,
                    )
                    alter = build_alter_table_command(
                        column_type_mapping=column_type_mapping(
                            copy, convert_column_type, lambda item: 'LONGTEXT'),
                        columns=list(copy['properties'].keys()),
                        full_table_name='db.Tbl', use_lowercase=lower)
                    cases.append(dict(schema=name, unique=unique, keys=keys, lower=lower,
                                      create=create, alter=alter))
    return cases


MYSQL_TYPES = {
    'integer': {'type': ['null', 'integer']},
    'boolean': {'type': ['null', 'boolean']},
    'number': {'type': ['null', 'number']},
    'object': {'type': ['null', 'object']},
    'datetime': {'type': ['null', 'string'], 'format': 'date-time'},
    'string': {'type': ['null', 'string']},
}


def mysql_cells():
    """What the MySQL destination writes for each value: the SQL expression of a cell
    (`CAST('...' AS type)`, a number, NULL), or the error building it. Every raw value
    into every column type, and the record sets through record preparation."""
    from mage_integrations.destinations.mysql.utils import (
        convert_array,
        convert_column_to_type,
        convert_column_type,
    )
    from mage_integrations.destinations.sql.utils import (
        build_insert_command,
        column_type_mapping,
    )

    def cell(schema, column, record):
        mapping = column_type_mapping(schema, convert_column_type, lambda item: 'LONGTEXT')
        try:
            _, values = build_insert_command(
                column_type_mapping=mapping, columns=[column], records=[record],
                convert_array_func=convert_array,
                convert_column_to_type_func=convert_column_to_type,
                string_parse_func=lambda x, y: x.replace('\\', '\\\\'),
                json_object_values=True, escape_json=True, stringify_values=False)
            return dict(sql=values[0][0])
        except Exception as error:
            return dict(error=type(error).__name__)

    cases = []
    for raw in VALUES:
        for type_name, property_schema in MYSQL_TYPES.items():
            schema = {'properties': {'v': json.loads(json.dumps(property_schema))}}
            cases.append(dict(json=raw, type=type_name,
                              **cell(schema, 'v', dict(v=json.loads(raw)))))
    destination = _mysql_destination()
    for name, records in RECORDS.items():
        schema = json.loads(json.dumps(SCHEMAS[name]))
        destination.schemas = {name: schema}
        for record_in in records:
            raw = json.dumps(record_in)
            record = destination._Destination__prepare_record(
                name, schema, dict(record=json.loads(raw)), {})
            for column in schema['properties']:
                cases.append(dict(json=raw, schema=name, column=column,
                                  **cell(json.loads(json.dumps(schema)), column, record)))
    return cases


SDK_NAMES = NAMES + ['1abc', '  padded  ', 'a-b.c d', '数据', '!!!', 'x²', 'Größe', '9', 'MiXeD']


def sdk_names():
    """singer-sdk's conform_name (SQLSink), as the ClickHouse destination names columns
    and tables; an error where Python fails (a name of characters it strips)."""
    import warnings

    warnings.simplefilter('ignore')
    from mage_integrations.destinations.sqlsink import SQLSink

    cases = []
    for name in SDK_NAMES:
        try:
            cases.append(dict(name=name, conformed=SQLSink.conform_name(None, name)))
        except Exception as error:
            cases.append(dict(name=name, error=type(error).__name__))
    return cases


CLICKHOUSE_TYPES = [
    {'type': ['integer']}, {'type': ['null', 'integer']}, {'type': 'number'},
    {'type': ['boolean', 'null']}, {'type': ['string'], 'format': 'date-time'},
    {'type': ['null', 'string'], 'format': 'date'}, {'type': ['string'], 'format': 'time'},
    {'type': ['object']}, {'type': ['array', 'null']}, {}, {'type': ['string', 'integer']},
    {'type': 'null'}, {'type': ['number', 'null'], 'format': 'date-time'},
    {'anyOf': [{'type': 'string', 'format': 'date-time'}, {'type': 'null'}]},
    {'type': ['integer', 'number']},
]


def clickhouse_types():
    """The ClickHouse destination's type of each JSON schema (to_sql_type)."""
    import warnings

    warnings.simplefilter('ignore')
    from mage_integrations.destinations.clickhouse.target_clickhouse.sinks import (
        ClickhouseConnector,
    )

    def text(sql_type):
        name = type(sql_type).__name__
        if name == 'Nullable':
            return f'Nullable({text(sql_type.nested_type)})'
        if name == 'DateTime64':
            return f"DateTime64({sql_type.precision}, '{sql_type.timezone}')"
        return {'Boolean': 'Bool'}.get(name, name)

    return [dict(schema=schema, type=text(ClickhouseConnector.to_sql_type(None, schema)))
            for schema in CLICKHOUSE_TYPES]


SDK_DATES = [
    '2024-02-29', '2024-02-29T12:34:56', '2024-02-29 12:34:56', '2024-02-29T12:34:56.5',
    '2024-02-29T12:34:56.123456', '2024-02-29T12:34:56.1234567', '2024-02-29T12:34:56Z',
    '2024-02-29T12:34:56.789+02:00', '2024-02-29T23:30:00-05:30', '2024-02-29T12:34:56+0200',
    '2024-02-29T12:34:56+02', '2024-02-29T12:34', '2024-02-29T12', '2024-05', '2024',
    '20240229', '20240229T123456', '2024/02/29', '2024/02/29 12:34:56', '10:30', '10:30:15',
    '10:30:15.25', '2024-02-29T00:00:00z', '2024-02-29 12:34:56 +00:00', ' 2024-02-29 ',
    '2024-13-01', '2024-02-30', 'not a date', 'Feb 29 2024', '29/02/2024', '02/29/2024',
    '2024-02-29T24:00:00', '1969-12-31T23:59:59.999999Z', '9999-12-31T23:59:59.999999',
    '2024-02-29T12:34:56.000000+00:00', '2024-W09-4',
    # Month names, weekdays, ordinals, AM and PM, UTC and GMT.
    '29 Feb 2024', 'February 29, 2024', 'Thu, 29 Feb 2024 12:34:56 +0000',
    'Thu, 29 Feb 2024 12:34:56 GMT', 'Feb 29 2024 3:04 PM', 'Feb 29 2024 3:04pm', '2024-Feb-29',
    '29-Feb-2024', 'Thursday, February 29th, 2024', 'Feb 2024', 'FEBRUARY 29 2024',
    'Sept 3 2024', 'Sep. 3, 2024', 'Feb 29 2024 12 AM', 'Feb 29 2024 12:30 am', '2024 Feb 29',
    'Feb 29 2024 at 10:00', 'Feb 29 2024 10:00 UTC', '29 February 2024 23:59:59.5',
    'Feb 29 2024 10:00 -05:30', 'Tue Feb 29 2024', 'Thu 2024-02-29 10:00', 'Feb 29th 2024',
    '29th of February 2024', '2024-02-29 10:00 PM', '2024-02-29 12:00 AM', '10:30 pm',
    '2024-02-29 10:00 utc', 'Feb 29 2024 10:00:00Z', 'Feb 29, 2024, 10:00', 'Feb 29 2024T10:00',
    'Dec 31 2024 11:59:59 PM -01:00',
    # dateutil refuses these.
    'Feb 29', 'Feb 30 2024', 'Febr 29 2024', 'Feb 29 2024 13 PM', 'Feb 29 2024 UTC',
    'March 1 2024 noon', '1 Mar 2024 10:00 Europe/Paris', 'Feb Mar 2024', '2024-02-29 0:00 PM',
    # dateutil writes these, and the engine refuses them: a zone it dropped, a year read
    # by today's century, a year it took from 1970, a weekday alone.
    'Feb 29 2024 10:00 EST', 'Feb 3 24', '3 Feb 24', 'Feb 28', 'Monday',
]


def sdk_dates():
    """What the singer-sdk destinations make of a date or date-time value: parsed by
    parse_datelike (dateutil), then written by the ClickHouse sink as UTC text without an
    offset; or the error parsing it."""
    import datetime as datetime_module

    from mage_integrations.destinations.sink import parse_datelike

    cases = []
    for text in SDK_DATES:
        for kind in ('date-time', 'date'):
            try:
                value = parse_datelike(text, kind)
            except Exception as error:
                cases.append(dict(text=text, kind=kind, error=type(error).__name__))
                continue
            # The search destinations' client sent the parsed value's isoformat().
            iso = value.isoformat()
            if value.tzinfo is not None:
                value = value.astimezone(datetime_module.timezone.utc).replace(tzinfo=None)
            cases.append(dict(text=text, kind=kind, iso=iso,
                              written=value.strftime('%Y-%m-%d %H:%M:%S.%f')))
    return cases


def source_plans_mysql():
    """The same scenarios through the MySQL source."""
    from mage_integrations.sources.mysql import MySQL

    return source_plans(MySQL, dict(database='shop', host='h', password='p', port=3306,
                                    username='u'))



# (table, default, key, name, type, nullable) as the discovery queries return them.
DISCOVERY_ROWS = {
    'postgresql': [
        ('orders', "nextval('orders_id_seq'::regclass)", 'PRIMARY KEY', 'id', 'bigint', 'NO'),
        ('orders', None, 'UNIQUE', 'code', 'character varying(20)', 'NO'),
        ('orders', None, 'FOREIGN KEY', 'customer_id', 'integer', 'YES'),
        ('orders', None, None, 'amount', 'numeric(12,2)', 'YES'),
        ('orders', None, None, 'ratio', 'double precision', 'YES'),
        ('orders', None, None, 'r', 'real', 'YES'),
        ('orders', None, None, 'paid', 'boolean', 'YES'),
        ('orders', 'now()', None, 'created', 'timestamp with time zone', 'NO'),
        ('orders', None, None, 'day', 'date', 'YES'),
        ('orders', None, None, 'local', 'timestamp without time zone', 'YES'),
        ('orders', None, None, 'tm', 'time without time zone', 'YES'),
        ('orders', None, None, 'wait', 'interval', 'YES'),
        ('orders', None, None, 'at', 'point', 'YES'),
        ('orders', None, None, 'doc', 'jsonb', 'YES'),
        ('orders', None, None, 'raw', 'json', 'YES'),
        ('orders', None, None, 'uid', 'uuid', 'YES'),
        ('orders', None, None, 'note', 'text', 'YES'),
        ('orders', None, None, 'tags', 'text[]', 'YES'),
        ('orders', None, None, 'nums', 'integer[]', 'YES'),
        ('orders', None, None, 'ids', 'uuid[]', 'YES'),
        ('orders', None, None, 'times', 'timestamp with time zone[]', 'YES'),
        ('orders', None, None, 'flags', 'boolean[]', 'YES'),
        ('orders', None, None, 'bin', 'bytea', 'YES'),
        ('orders', None, None, 'small', 'smallint', 'YES'),
        ('orders', None, None, 'Mixed Case', 'TEXT', 'YES'),
        ('orders', None, None, 'año', 'text', 'YES'),
        # A column in two constraints comes twice.
        ('pairs', None, 'PRIMARY KEY', 'a', 'integer', 'NO'),
        ('pairs', None, 'UNIQUE', 'a', 'integer', 'NO'),
        ('pairs', None, 'PRIMARY KEY', 'b', 'text', 'NO'),
        ('pairs', None, None, 'c', 'money', None),
        ('empty_key', None, None, 'only', 'text', 'YES'),
    ],
    'mysql': [
        ('orders', None, 'PRI', 'id', 'bigint unsigned', 'NO'),
        ('orders', None, 'UNI', 'code', 'varchar(20)', 'NO'),
        ('orders', None, 'MUL', 'customer_id', 'int', 'YES'),
        ('orders', None, '', 'amount', 'decimal(12,2)', 'YES'),
        ('orders', None, '', 'f', 'float', 'YES'),
        ('orders', None, '', 'd', 'double', 'YES'),
        ('orders', None, '', 'flag', 'tinyint(1)', 'YES'),
        ('orders', None, '', 'small', 'smallint unsigned', 'YES'),
        ('orders', 'CURRENT_TIMESTAMP', '', 'created', 'timestamp', 'NO'),
        ('orders', None, '', 'dt', 'datetime(6)', 'YES'),
        ('orders', None, '', 'day', 'date', 'YES'),
        ('orders', None, '', 'y', 'year', 'YES'),
        ('orders', None, '', 'tm', 'time', 'YES'),
        ('orders', None, '', 'doc', 'json', 'YES'),
        ('orders', None, '', 'note', 'text', 'YES'),
        ('orders', None, '', 'e', "enum('a','b')", 'YES'),
        ('orders', None, '', 'b', 'bit(1)', 'YES'),
        ('orders', None, '', 'blob', 'blob', 'YES'),
        ('orders', None, '', 'point', 'point', 'YES'),
        ('orders', None, '', 'bi', 'BIGINT', 'YES'),
        ('t2', None, 'PRI', 'a', 'int', 'NO'),
        ('t2', None, 'PRI', 'b', 'int', 'NO'),
    ],
}


def discovery():
    """
    What the PostgreSQL and MySQL sources' discovery asks for and builds from the rows its
    query returns, without a database: the query (all streams, some), the catalog, and the
    text `--discover` and `--discover --discover_streams` print.
    """
    import contextlib
    import io

    from mage_integrations.sources.mysql import MySQL
    from mage_integrations.sources.postgresql import PostgreSQL

    sources = {
        'postgresql': (PostgreSQL, dict(database='db', host='h', password='p', port=5432,
                                        username='u', schema='shop')),
        'mysql': (MySQL, dict(database='shop', host='h', password='p', port=3306,
                              username='u')),
    }
    out = {}
    for name, (Source, config) in sources.items():
        rows = DISCOVERY_ROWS[name]
        for streams in (None, ['orders', 'pairs', 't2']):
            queries = []

            class Recorder:
                def load(self, sql, queries=queries, rows=rows):
                    # A database answers the query: only the tables it names, if it names any.
                    queries.append(sql)
                    named = 'relname IN (' in sql or 'TABLE_NAME IN (' in sql
                    return [r for r in rows if not named or f"'{r[0]}'" in sql]

            def run(Source=Source, config=config, streams=streams, **modes):
                source = Source(config=dict(config), selected_streams=streams, verbose=0,
                                **modes)
                source.build_connection = lambda *a, **k: Recorder()
                buffer = io.StringIO()
                with contextlib.redirect_stdout(buffer):
                    source.process()
                return buffer.getvalue()

            discovered = run(discover_mode=True)
            listed = run(discover_mode=True, discover_streams_mode=True)
            key = f'{name}_{"some" if streams else "all"}'
            out[key] = dict(source=name, config=config, streams=streams, rows=[
                list(r) for r in rows], queries=queries, discover=discovered,
                discover_streams=listed)
    return out

# The singer-sdk sinks (MongoDB) validate with jsonschema's Draft7Validator and FormatChecker.
VALIDATION7_SCHEMAS = {
    'draft7': {'type': 'object', 'properties': {
        'i': {'type': ['integer']}, 'n': {'type': ['null', 'number'], 'exclusiveMinimum': 0,
                                          'exclusiveMaximum': 10},
        'm': {'type': 'number', 'minimum': 1, 'maximum': 2, 'multipleOf': 0.5},
        'c': {'const': 1}, 'cs': {'const': {'a': [1, 'x']}},
        'e': {'enum': [1, 'two', None, [1]]},
        'has': {'type': 'array', 'contains': {'type': 'string'}},
        'names': {'type': 'object', 'propertyNames': {'pattern': '^[a-z]+$'}},
        'cond': {'if': {'type': 'integer'}, 'then': {'minimum': 5},
                 'else': {'type': 'string'}},
        'yes': True, 'no': False,
        'dep': {'type': 'object', 'dependencies': {'a': ['b'], 'c': {'required': ['d']}}},
        'items': {'type': 'array', 'items': [{'type': 'integer'}], 'additionalItems': False},
        'o': {'type': 'object', 'properties': {'k': {'type': 'string'}}, 'required': ['k'],
              'additionalProperties': False},
        'ref': {'$ref': '#/definitions/small'},
        'any': {'type': 'any'},
    }, 'definitions': {'small': {'type': 'integer', 'maximum': 3}}},
    'formats': {'type': 'object', 'properties': {
        'dt': {'type': ['null', 'string'], 'format': 'date-time'},
        'd': {'type': ['null', 'string'], 'format': 'date'},
        't': {'type': ['null', 'string'], 'format': 'time'},
        'mail': {'type': 'string', 'format': 'email'},
        'v4': {'type': 'string', 'format': 'ipv4'},
        'v6': {'type': 'string', 'format': 'ipv6'},
        'u': {'type': 'string', 'format': 'uuid'},
        'num': {'type': 'integer', 'format': 'date-time'},
    }},
}

VALIDATION7_RECORDS = {
    'draft7': [
        {}, {'i': 1}, {'i': 1.0}, {'i': 1.5}, {'i': True}, {'i': 10 ** 30}, {'i': '1'},
        {'i': None}, {'n': 0}, {'n': 0.001}, {'n': 10}, {'n': 9.99}, {'n': None}, {'n': True},
        {'m': 1}, {'m': 1.5}, {'m': 2.5}, {'m': 1.25}, {'m': 0.5},
        {'c': 1}, {'c': 1.0}, {'c': True}, {'c': '1'}, {'cs': {'a': [1, 'x']}},
        {'cs': {'a': [1.0, 'x']}}, {'cs': {'a': [True, 'x']}}, {'cs': {'a': [1]}},
        {'e': 1}, {'e': True}, {'e': None}, {'e': [1]}, {'e': [1.0]}, {'e': 'one'},
        {'has': ['x']}, {'has': [1, 'y']}, {'has': [1, 2]}, {'has': []},
        {'names': {'ab': 1}}, {'names': {'Ab': 1}}, {'names': {}},
        {'cond': 7}, {'cond': 3}, {'cond': 'x'}, {'cond': 1.5}, {'cond': None},
        {'yes': [1, {'a': None}]}, {'no': 1}, {'no': None},
        {'dep': {'a': 1, 'b': 2}}, {'dep': {'a': 1}}, {'dep': {'c': 1, 'd': 1}}, {'dep': {'c': 1}},
        {'dep': {'b': 1}}, {'items': [1]}, {'items': [1, 2]}, {'items': ['x']}, {'items': []},
        {'o': {'k': 'v'}}, {'o': {'k': 1}}, {'o': {}}, {'o': {'k': 'v', 'z': 1}},
        {'ref': 3}, {'ref': 4}, {'ref': 'x'}, {'any': 1},
    ],
    'formats': [
        {'dt': '2024-01-02T03:04:05Z'}, {'dt': '2024-01-02T03:04:05.123456+02:00'},
        {'dt': '2024-01-02t03:04:05z'}, {'dt': '2024-01-02 03:04:05Z'},
        {'dt': '2024-01-02T03:04:05'}, {'dt': '2024-02-30T00:00:00Z'},
        {'dt': '2024-02-29T23:59:59-23:59'}, {'dt': '2023-02-29T00:00:00Z'},
        {'dt': '0000-01-01T00:00:00Z'}, {'dt': '2024-01-02T24:00:00Z'},
        {'dt': '2024-01-02T03:04:60Z'}, {'dt': '2024-1-02T03:04:05Z'},
        {'dt': '2024-01-02T03:04:05.Z'}, {'dt': '2024-01-02T03:04:05+0200'},
        {'dt': '２０２４-01-02T03:04:05Z'}, {'dt': None}, {'dt': ''},
        {'d': '2024-02-29'}, {'d': '2023-02-29'}, {'d': '2024-13-01'}, {'d': '2024-1-01'},
        {'d': '2024-01-02T00:00:00'}, {'d': '20240102'}, {'d': '0000-01-01'}, {'d': '9999-12-31'},
        {'t': '12:34:56'}, {'t': '1:2:3'}, {'t': '23:59:61'}, {'t': '23:59:62'},
        {'t': '24:00:00'}, {'t': '12:34:56Z'}, {'t': '12:34:56.5'}, {'t': '12:34'},
        {'t': ' 12:34:56'}, {'t': '07:08:09'},
        {'mail': 'a@b'}, {'mail': '@'}, {'mail': 'nobody'}, {'mail': ''},
        {'v4': '10.0.0.1'}, {'v4': '10.0.0.01'}, {'v4': '256.0.0.1'}, {'v4': '1.2.3'},
        {'v4': '0.0.0.0'}, {'v4': ' 1.2.3.4'}, {'v4': '1.2.3.4 '}, {'v4': '01.2.3.4'},
        {'v6': '::1'}, {'v6': 'fe80::1%eth0'}, {'v6': '2001:db8::'}, {'v6': '::ffff:1.2.3.4'},
        {'v6': '1::2::3'}, {'v6': '12345::'}, {'v6': '1:2:3:4:5:6:7:8'},
        {'v6': '1:2:3:4:5:6:7:8:9'}, {'v6': 'g::1'}, {'v6': ''}, {'v6': '::ffff:1.2.3.04'},
        {'u': '01234567-89ab-cdef-0123-456789abcdef'},
        {'u': '01234567-89AB-CDEF-0123-456789ABCDEF'},
        {'u': '0123456789abcdef0123456789abcdef'},
        {'u': '{01234567-89ab-cdef-0123-456789abcdef}'},
        {'u': 'urn:uuid:01234567-89ab-cdef-0123-456789abcdef'},
        {'u': '01234567-89ab-cdef-0123-456789abcdeg'}, {'u': '01234567-89ab-cdef-0123456789abcdef'},
        {'num': 5},
    ],
}


def validation_draft7():
    from jsonschema import Draft7Validator, FormatChecker

    cases = []
    for name, records in VALIDATION7_RECORDS.items():
        validator = Draft7Validator(VALIDATION7_SCHEMAS[name], format_checker=FormatChecker())
        for record in records:
            raw = json.dumps(record)
            try:
                validator.validate(json.loads(raw))
                cases.append(dict(schema=name, record=raw, ok=True, error=None))
            except Exception as error:
                cases.append(dict(schema=name, record=raw, ok=False,
                                  error=f'{type(error).__name__}: {str(error)[:200]}'))
    return cases


MONGODB_COERCE = [
    ('integer', ['42', ' -7 ', '+5', '1_000', '٣', '1.5', 'x', '', True, False, 1.9, -1.9, 1e20,
                 [1], {'a': 1}, None, 7]),
    ('number', ['1.5', ' 2 ', '1e3', 'nan', 'inf', '-Infinity', '1_0.5', 'x', True, 3, 2.5,
                [1], None]),
    ('boolean', ['yes', 'Y', ' true ', 'On', '0', 'off', 'F', 'maybe', '', 1, 0, 2, 1.0, 0.0,
                 None, [1], True]),
    ('object', ['{"a": [1, 2]}', '{}', '[1]', '1', 'x', "{'a': 1}", [1], 5, None, {'k': 1}]),
    ('array', ["['x', 'y']", '[1, {"k": None}]', '[]', '(1, 2)', '[True, None]', '{1, 2}',
               'x', '"x"', '1', 5, {'a': 1}, None, [1]]),
    ('string', [5, 1.5, -0.0, 1e300, 10 ** 20, True, None, {'a': 1, 'b': [None, 'x']},
                ['t', 2], {'q': "it's"}, 'x']),
]


def mongodb_coerce():
    """What MongoDbSink.preprocess_record makes of a value of a column of one type (and of
    the same type with null): the value stored, or the error."""
    from mage_integrations.destinations.mongodb.target_mongodb.sinks import MongoDbSink

    class Sink:
        pass

    cases = []
    for kind, values in MONGODB_COERCE:
        for types in ([kind], ['null', kind]):
            for value in values:
                sink = Sink()
                sink.schema = {'properties': {'v': {'type': types}}}
                try:
                    out = MongoDbSink.preprocess_record(sink, {'v': value}, {})['v']
                    if isinstance(out, float) and out != out:
                        out = 'NaN'
                    elif isinstance(out, float) and out in (float('inf'), float('-inf')):
                        out = 'Infinity' if out > 0 else '-Infinity'
                    elif isinstance(out, tuple):
                        out = dict(tuple=list(out))
                    elif isinstance(out, set):
                        out = dict(set=sorted(out))
                    cases.append(dict(types=types, value=value, out=out))
                except Exception as error:
                    cases.append(dict(types=types, value=value, error=type(error).__name__))
    return cases


def formats_draft7():
    """jsonschema's FormatChecker on the formats the engine checks."""
    from jsonschema import FormatChecker

    checker = FormatChecker()
    values = {
        name: [r[key] for r in VALIDATION7_RECORDS['formats'] for key in r if key == field
               and isinstance(r[key], str)]
        for name, field in (('date-time', 'dt'), ('date', 'd'), ('time', 't'),
                            ('email', 'mail'), ('ipv4', 'v4'), ('ipv6', 'v6'), ('uuid', 'u'))
    }
    return [dict(format=name, value=value, ok=checker.conforms(value, name))
            for name, texts in values.items() for value in texts]


def kept(name, compute):
    """
    A fixture recorded from a Python program, or, once the program is removed (ADR-0050,
    Rust only), the fixture as it was last recorded: it stays the specification.
    """
    try:
        return compute()
    except ImportError:
        # A connector folder left with its README and templates imports as an empty package:
        # the name is missing rather than the module.
        return json.loads((GOLDEN / f'{name}.json').read_text())


def main():
    GOLDEN.mkdir(parents=True, exist_ok=True)
    write_word_table()
    fixtures = dict(
        schemas=SCHEMAS, values=values(), floats=floats(), names=names(),
        postgres_types=kept('postgres_types', postgres_types),
        postgres_ddl=kept('postgres_ddl', postgres_ddl),
        postgres_arrays=kept('postgres_arrays', postgres_arrays), latest_by_key=latest(),
        postgres_values=kept('postgres_values', postgres_values), literals=literals(),
        validation_schemas=VALIDATION_SCHEMAS, validation=validation(), driver=driver(),
        source_plans=kept('source_plans', source_plans),
        source_plans_mysql=kept('source_plans_mysql', source_plans_mysql),
        mysql_schemas=MYSQL_SCHEMAS, mysql_names=kept('mysql_names', mysql_names),
        mysql_ddl=kept('mysql_ddl', mysql_ddl), mysql_cells=kept('mysql_cells', mysql_cells),
        sdk_names=kept('sdk_names', sdk_names),
        clickhouse_types=kept('clickhouse_types', clickhouse_types),
        sdk_dates=sdk_dates(), discovery=kept('discovery', discovery),
        validation7_schemas=VALIDATION7_SCHEMAS, validation7=validation_draft7(),
        formats7=formats_draft7(), mongodb_coerce=kept('mongodb_coerce', mongodb_coerce),
    )
    pg_text = postgres_text_values()
    if pg_text is not None:
        fixtures['postgres_text_values'] = pg_text
    mysql = mysql_values()
    if mysql is not None:
        fixtures['mysql_values'] = mysql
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

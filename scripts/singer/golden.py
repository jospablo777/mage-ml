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


def main():
    GOLDEN.mkdir(parents=True, exist_ok=True)
    write_word_table()
    fixtures = dict(
        schemas=SCHEMAS, values=values(), floats=floats(), names=names(),
        postgres_types=postgres_types(), postgres_ddl=postgres_ddl(),
        postgres_arrays=postgres_arrays(), latest_by_key=latest(),
        postgres_values=postgres_values(), literals=literals(),
        validation_schemas=VALIDATION_SCHEMAS, validation=validation(), driver=driver(),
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

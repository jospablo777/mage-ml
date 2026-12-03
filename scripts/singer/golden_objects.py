"""
Golden fixtures for the Rust S3 and Google Cloud Storage Singer destinations (ADR-0050):
the Parquet and CSV files the Python programs write for a batch of records, recorded from
their own functions (frame_from_records, parquet_frame, datetime_column, to_parquet,
to_csv), and how pandas parses ISO 8601 text.

    uv run python scripts/singer/golden_objects.py

Writes crates/connector-objectstore/tests/golden/*.json under mage_ai/pipeline_services/service.
"""
import base64
import datetime as dt
import io
import json
import math
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
GOLDEN = (ROOT / 'mage_ai' / 'pipeline_services' / 'service' / 'crates'
          / 'connector-objectstore' / 'tests' / 'golden')

sys.path.insert(0, str(ROOT / 'mage_integrations'))

import pandas as pd  # noqa: E402
import pyarrow.parquet as pq  # noqa: E402

from mage_integrations.destinations.amazon_s3 import datetime_column  # noqa: E402
from mage_integrations.utils.frames import (  # noqa: E402
    frame_from_records,
    nested_values_as_json,
    parquet_frame,
)

ISO = [
    '2026-01-01', '2026-01-01 00:00:00', '2026-01-01T00:00', '2026-01-01T00:00:00.5',
    '2026-01-01T00:00:00.123456', '2026-01-01T00:00:00.1234567', '2026-01-01T00:00:00.123456789',
    '2026-01-01T00:00:00Z', '2026-01-01T00:00:00.000Z', '2026-01-01T00:00:00+0200',
    '2026-01-01T00:00:00+02', '2026-01-01T00:00:00+02:00', '2026-01-01T00:00:00-05:30',
    '2026-01-01T00:00:00 +02:00', '2026-01', '2026', '20260101', '2026-1-2', ' 2026-01-01',
    '2026-01-01 ', '2026-01-01T24:00:00', '01/02/2026', '2026-01-01t00:00:00z', '2026-13-01',
    '2026-02-30', '2026-01-01T00:00:00,5', '2026-01-01T25:00:00', '2026-01-01T00:60:00',
    '2026-01-01T00:00:60', '1969-12-31T23:59:59.999999Z', '0001-01-01', '9999-12-31T23:59:59',
    '2026-01-01T00:00:00+14:00', '2026-01-01T00:00:00+24:00', '2026-01-01T00:00:00.Z',
    '2026-01-01T1:2:3', '2026-01-01T00', '2026-01-01T00:00:00Z ', '', '2026-01-01Z',
    '+2026-01-01', '2026-01-01T00:00:00.1234567891', '2024-02-29', '2023-02-29',
    '2026-W01', '2026-001', '2026-01-01T12:00:00.000000-00:00', '2026-01-01T00:00:00+0530',
    '2026/01/02', '2026.01.02', '2026 01 02', '2026\\01\\02', '2026-01/02',
    '2026-01-01T00:00:00 ', '2026-01-01T0000', '2026-01-01T000000', '2026-01-01T00:00:00+2',
    '-2026-01-01', '2026-01-01T00:00:00.123+02:00', '2026-01-01T00:00:00-0000',
    '2026-1-02T3:04', '2026-01-1', '202601', '2026011', '2026-01-01T00:00:00+02:0',
    '2026-01-01T00:00:00+02:00Z', '2026-01-01T00:00:00Z+02:00', '\t2026-01-01', '2026-01-01\t00:00',
    '2026-01-01T00:00:00+02:00 ', '2026-01-01T00:00:', '2026-01-01T00:', '2026-01-01T',
    '2026-01-01T00:00:00.', '2026-01-01T001', '2026-01-01T1', '2026-01-01T1:30',
    '2026-02-29', '2000-02-29', '1900-02-29', '2026-04-31', '2026-00-01', '2026-01-00',
    '99999-01-01', '0000-01-01', '1677-09-21', '2262-04-12', '2026-01-01T23:59:59.999999999',
    '2026-01-01T00:00:00.000000001', '2026-01-01T00:00:00.0000001Z', '2026-01-01T00:00:00+23:59',
    '2026-01-01T00:00:00+00:60', '2026-01-01T00:00:00-23', '2026-01-01T00:00:00+1:00',
    'NaT', 'nat', 'NAT', 'nan', 'NaN', 'NAN', 'None', 'none', 'null', ' ', '2300-01-01',
    '2300-01-01T00:00:00.123456789', '1600-01-01T00:00:00.1234567',
]


def iso_datetimes():
    """Each text alone: parsed (microseconds since the epoch, the unit pandas chose, the
    offset in seconds or None) or refused."""
    cases = []
    for text in ISO:
        try:
            parsed = pd.to_datetime(pd.Series([text]), format='ISO8601')
        except (ValueError, OverflowError) as error:
            cases.append(dict(text=text, error=str(error).split('\n')[0][:80]))
            continue
        value = parsed.iloc[0]
        if pd.isna(value):
            cases.append(dict(text=text, null=True))
            continue
        tz = parsed.dt.tz
        offset = None if tz is None else int(value.utcoffset().total_seconds())
        utc = value.tz_convert('UTC').tz_localize(None) if tz is not None else value
        micros = (utc - pd.Timestamp('1970-01-01')) // pd.Timedelta(microseconds=1)
        cases.append(dict(text=text, micros=int(micros), offset=offset,
                          unit=str(parsed.dtype).split('[')[1].split(',')[0].rstrip(']')))
    return cases


def plain(value):
    """A Parquet value as JSON."""
    if isinstance(value, float) and math.isnan(value):
        return 'NaN'
    if isinstance(value, dt.datetime):
        return value.isoformat()
    if isinstance(value, bytes):
        return base64.b64encode(value).decode()
    if isinstance(value, dict):
        return {k: plain(v) for k, v in value.items()}
    if isinstance(value, list):
        return [plain(v) for v in value]
    return value


# (name, records as JSON text, properties, S3's date-time columns and header format)
BATCHES = [
    ('scalars', [dict(i=1, f=1.5, b=True, s='a', n=None),
                 dict(i=2, f=None, b=False, s=None, n=None)], None, False, None),
    ('integers_with_nulls', [dict(i=2**53 + 1), dict(i=None), dict(i=-2**63)], None, False, None),
    ('integer_schema_floats', [dict(i=2.0), dict(i=3)], {'i': {'type': ['integer']}}, False, None),
    ('integer_schema_fraction', [dict(i=2.5), dict(i=3)], {'i': {'type': ['integer']}},
     False, None),
    ('number_schema_ints', [dict(x=1), dict(x=2)], {'x': {'type': ['number']}}, False, None),
    ('number_schema_ints_null', [dict(x=1), dict(x=None)], {'x': {'type': ['number']}},
     False, None),
    ('ints_and_floats', [dict(x=1), dict(x=2.5), dict(x=None)], None, False, None),
    ('big_ints', [dict(x=2**64), dict(x=1)], None, False, None),
    ('big_ints_typed', [dict(x=2**64), dict(x=1)], {'x': {'type': ['integer']}}, False, None),
    ('booleans_with_nulls', [dict(x=True), dict(x=None)], None, False, None),
    ('strings', [dict(x='ñ "q"\n,'), dict(x=''), dict(x=None)], None, False, None),
    ('dicts', [dict(x={'a': 1, 'n': {'z': [1.5]}}), dict(x={'b': 'y', 'a': None}), dict(x={}),
               dict(x=None)], None, False, None),
    ('lists', [dict(x=[1, 2]), dict(x=[]), dict(x=None), dict(x=[3, None])], None, False, None),
    ('lists_of_dicts', [dict(x=[{'a': 1}, {'b': 2.5}]), dict(x=[])], None, False, None),
    ('lists_ints_floats', [dict(x=[1, 2.5])], None, False, None),
    ('all_null', [dict(x=None), dict(x=None)], None, False, None),
    ('mixed_text', [dict(x='a'), dict(x=1.5), dict(x=True), dict(x={'k': [1]}), dict(x=None)],
     None, False, None),
    ('bool_and_int', [dict(x=True), dict(x=1)], None, False, None),
    ('dict_and_list', [dict(x={'a': 1}), dict(x=[1])], None, False, None),
    ('nested_mixed', [dict(x={'a': 1}), dict(x={'a': 'b'})], None, False, None),
    ('missing_keys', [dict(a=1), dict(b='x'), dict(a=2, c=True)], None, False, None),
    ('floats', [dict(x=0.1), dict(x=-0.0), dict(x=1e300), dict(x=5e-324), dict(x=1e16),
                dict(x=123456789.123)], None, False, None),
    ('internal_columns', [dict(id=1, _mage_created_at='2026-12-03 00:00:00.000000',
                               _mage_updated_at='2026-12-03 00:00:00.000000')], None, False, None),
    ('s3_dates_utc', [dict(at='2026-03-08T01:00:00-05:00'), dict(at='2026-03-08T03:00:00-04:00'),
                      dict(at=None)], {'at': {'type': ['null', 'string'], 'format': 'date-time'}},
     True, None),
    ('s3_dates_naive', [dict(at='2026-01-01'), dict(at='2026-01-01 05:06:07.123456789')],
     {'at': {'type': ['string'], 'format': 'date-time'}}, True, None),
    ('s3_dates_null', [dict(at=None), dict(at=None)],
     {'at': {'type': ['null', 'string'], 'format': 'date-time'}}, True, None),
    ('s3_dates_bad', [dict(at='01/02/2026')],
     {'at': {'type': ['string'], 'format': 'date-time'}}, True, None),
    ('s3_dates_missing_column', [dict(id=1)],
     {'id': {'type': ['integer']}, 'at': {'type': ['string'], 'format': 'date-time'}}, True, None),
    ('s3_dates_midnight', [dict(at='2026-01-01'), dict(at='2026-01-02T00:00:00'), dict(at=None)],
     {'at': {'type': ['string'], 'format': 'date-time'}}, True, None),
    ('s3_dates_seconds', [dict(at='2026-01-01T05:06:07'), dict(at='2026-01-02')],
     {'at': {'type': ['string'], 'format': 'date-time'}}, True, None),
    ('s3_dates_micros', [dict(at='2026-01-01T05:06:07.5'), dict(at='2026-01-02')],
     {'at': {'type': ['string'], 'format': 'date-time'}}, True, None),
    ('s3_dates_millis', [dict(at='2026-01-01T05:06:07.123'), dict(at='2026-01-02')],
     {'at': {'type': ['string'], 'format': 'date-time'}}, True, None),
    ('s3_dates_utc_midnight', [dict(at='2026-01-01T00:00:00Z')],
     {'at': {'type': ['string'], 'format': 'date-time'}}, True, None),
    ('s3_dates_utc_fraction', [dict(at='2026-01-01T00:00:00.25Z'), dict(at='2026-01-01T00:00:00Z')],
     {'at': {'type': ['string'], 'format': 'date-time'}}, True, None),
    ('s3_dates_utc_nanos', [dict(at='2026-01-01T00:00:00.123456789+01:00')],
     {'at': {'type': ['string'], 'format': 'date-time'}}, True, None),
    ('s3_dates_before_1970', [dict(at='1969-12-31T23:59:59.999999999Z'), dict(at='1900-01-01')],
     {'at': {'type': ['string'], 'format': 'date-time'}}, True, None),
    ('s3_dates_with_other_columns', [dict(id=1, at='2026-01-01T00:00:00Z', v='x')],
     {'id': {'type': ['integer']}, 'at': {'type': ['string'], 'format': 'date-time'},
      'v': {'type': ['string']}}, True, None),
    ('unsigned', [dict(x=2**63), dict(x=1)], None, False, None),
    ('unsigned_null', [dict(x=2**63), dict(x=None)], None, False, None),
    ('unsigned_max_null', [dict(x=2**64 - 1), dict(x=None)], None, False, None),
    ('unsigned_max', [dict(x=2**64 - 1), dict(x=1)], {'x': {'type': ['integer']}}, False, None),
    ('past_uint64', [dict(x=2**64), dict(x=1)], None, False, None),
    ('below_int64', [dict(x=-2**63 - 1), dict(x=1)], None, False, None),
    ('unsigned_negative', [dict(x=2**63), dict(x=-1)], None, False, None),
    ('unsigned_float', [dict(x=2**63), dict(x=1.5)], None, False, None),
    ('ints_only', [dict(x=1), dict(x=-2)], {'x': {'type': ['number']}}, False, None),
    ('lists_of_strings', [dict(x=['a', None]), dict(x=['b'])], None, False, None),
    ('lists_of_lists', [dict(x=[[1], []]), dict(x=[[None]])], None, False, None),
    ('lists_of_bools', [dict(x=[True, None])], None, False, None),
    ('lists_all_null', [dict(x=[None]), dict(x=[])], None, False, None),
    ('lists_empty', [dict(x=[]), dict(x=None)], None, False, None),
    ('dict_strings', [dict(x={'s': 'a', 'b': True, 'n': None})], None, False, None),
    ('dict_nested_list_mixed', [dict(x={'l': [1, 'a']})], None, False, None),
    ('dict_empty_only', [dict(x={}), dict(x=None)], None, False, None),
    ('dict_big_int', [dict(x={'n': 2**64})], None, False, None),
    ('dict_int_float', [dict(x={'n': 1}), dict(x={'n': 2.5})], None, False, None),
    ('list_int_bool', [dict(x=[1, True])], None, False, None),
    ('floats_nan_text', [dict(x=1.5), dict(x='NaN')], None, False, None),
    ('csv_quoting', [dict(a='x,y', b='q"', c='line\rbreak', d=' lead', e='')], None, False, None),
    ('csv_one_column_empty_string', [dict(a='')], None, False, None),
    ('integer_bools_typed', [dict(x=True), dict(x=2)], {'x': {'type': ['integer']}}, False, None),
    ('integer_big_float_typed', [dict(x=1e20), dict(x=2)], {'x': {'type': ['integer']}},
     False, None),
    ('integer_type_string', [dict(x=1), dict(x=None)], {'x': {'type': 'integer'}}, False, None),
    ('integer_strings_typed', [dict(x='1'), dict(x=2)], {'x': {'type': ['integer', 'string']}},
     False, None),
    ('s3_dates_number', [dict(at=5), dict(at='2026-01-01')],
     {'at': {'type': ['string', 'integer'], 'format': 'date-time'}}, True, None),
    ('json_floats', [dict(x=1 / 3), dict(x=1e16), dict(x=1e17), dict(x=123456789012.5),
                     dict(x=1e-5), dict(x=1e-16), dict(x=-2.5e-7), dict(x=0.1 + 0.2),
                     dict(x=1e300), dict(x=None), dict(x=12345678901234567890.0)],
     None, False, None),
    ('json_text', [dict(s='a/b "q" \\ é 🚀 \n\t\u0001'), dict(s='</script>')], None, False, None),
    ('json_nested', [dict(o={'a': [1, 2.5, None], 'b': {'c': 'd/e'}, 'f': 1 / 3})],
     None, False, None),
    ('gcs_dates_stay_text', [dict(at='2026-01-01T00:00:00Z')],
     {'at': {'type': ['string'], 'format': 'date-time'}}, False, None),
    ('s3_header_lower', [dict(Id=1, NaMe='x')], None, True, 'lower'),
    ('s3_header_upper', [dict(Id=1, NaMe='x')], None, True, 'upper'),
]


def frame(records, properties, s3_dates, header_format):
    df = frame_from_records(records, properties)
    if s3_dates:
        for column, settings in (properties or {}).items():
            if settings.get('format') == 'date-time' and column in df:
                df[column] = datetime_column(df[column], column)
        if header_format in ('lower', 'upper'):
            change = str.lower if header_format == 'lower' else str.upper
            df = df.rename(columns={c: change(c) for c in df.columns})
    return df


def object_batches():
    cases = []
    for name, records, properties, s3_dates, header_format in BATCHES:
        case = dict(name=name, records=[json.dumps(r) for r in records], properties=properties,
                    s3_dates=s3_dates, header_format=header_format)
        records = [json.loads(r) for r in case['records']]
        if not s3_dates:
            # --load_sample_data: the source's first page as pandas writes it.
            try:
                case['to_json'] = frame_from_records(records, properties).to_json(
                    date_format='iso', date_unit='us')
            except Exception as error:
                case['to_json_error'] = f'{type(error).__name__}: {str(error)[:120]}'
        try:
            df = frame(records, properties, s3_dates, header_format)
        except Exception as error:
            case['error'] = f'{type(error).__name__}: {str(error)[:120]}'
            cases.append(case)
            continue
        buffer = io.BytesIO()
        try:
            parquet_frame(df).to_parquet(buffer, coerce_timestamps='us',
                                         allow_truncated_timestamps=True)
            table = pq.read_table(io.BytesIO(buffer.getvalue()))
            case['parquet'] = [dict(name=f.name, type=str(f.type),
                                    values=plain(table.column(f.name).to_pylist()))
                               for f in table.schema]
            case['pandas'] = json.loads(table.schema.metadata[b'pandas'])
        except Exception as error:
            case['parquet_error'] = f'{type(error).__name__}: {str(error)[:120]}'
        csv = io.BytesIO()
        nested_values_as_json(df).to_csv(csv, index=False)
        case['csv'] = csv.getvalue().decode()
        cases.append(case)
    return cases


def main():
    GOLDEN.mkdir(parents=True, exist_ok=True)
    fixtures = dict(iso_datetimes=iso_datetimes(), object_batches=object_batches())
    for name, data in fixtures.items():
        (GOLDEN / f'{name}.json').write_text(
            json.dumps(data, indent=1, ensure_ascii=False) + '\n')
    print(f'Wrote {len(fixtures)} fixtures to {GOLDEN}.')


if __name__ == '__main__':
    main()

"""
Exact numbers for the file destinations (amazon_s3 and google_cloud_storage).

A column a source declares exact (format "decimal", from a database's decimal or numeric
column) was written as float64: 1234567890123456.78 became 1234567890123456.8. With a
declared scale (multipleOf 0.01 for decimal(p, 2)) it is now decimal(38, scale) in Parquet
and its digits in CSV; without one (numeric with no precision, or more than 38 digits), its
digits as text. The engine's writer (mage_singer::pandas) does the same.

A dataset whose newest Parquet file has the column as a double keeps it a double, and one
with a decimal or text column keeps that type: readers that merge the schemas of a
dataset's files fail on files of mixed types. `exact_numbers: false` in the config keeps
float64 for every column.
"""
import io
import json
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation, localcontext
from typing import Callable, Dict, List, Optional, Union

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

FORMAT_EXACT_NUMBER = 'decimal'
TEXT = 'text'
FLOAT = 'float'
DECIMAL_DIGITS = 38

# A column's form: a scale (decimal128(38, scale)), TEXT or FLOAT.
Form = Union[int, str]


class ExactFloat(float):
    """
    A JSON number a float cannot hold, with its text. Validation and every other column see
    the float, as before; exact columns take the text.
    """
    __slots__ = ('text',)


def parse_float(text: str) -> float:
    """json's parse_float for destinations with exact numbers."""
    # Up to 15 significant digits without an exponent: the float gives the same text back.
    if len(text) < 16 and 'e' not in text and 'E' not in text:
        return float(text)
    value = float(text)
    # Text a float's repr wrote, as most 16 and 17 digit numbers are.
    if repr(value) == text:
        return value
    try:
        if Decimal(repr(value)) == Decimal(text):
            return value
    except InvalidOperation:
        return value
    number = ExactFloat(text)
    number.text = text
    return number


def exact_form(prop) -> Optional[Form]:
    """A column's form from its schema; None for a column that is not exact."""
    if not isinstance(prop, dict) or prop.get('format') != FORMAT_EXACT_NUMBER:
        return None
    step = prop.get('multipleOf')
    scale = None
    if type(step) is int and step == 1:
        scale = 0
    elif type(step) is float:
        text = repr(step)
        if text.startswith('1e-') and text[3:].isdigit():
            scale = int(text[3:])
        elif text.startswith('0.') and text[2:] == '0' * (len(text) - 3) + '1':
            scale = len(text) - 2
    return scale if scale is not None and scale <= DECIMAL_DIGITS else TEXT


def exact_forms(properties: Optional[Dict]) -> Dict[str, Form]:
    forms = {}
    for name, prop in (properties or {}).items():
        form = exact_form(prop)
        if form is not None:
            forms[name] = form
    return forms


def existing_form(form: Form, arrow_type: Optional[pa.DataType]) -> Form:
    """The form a column keeps in a dataset whose newest file has it as arrow_type."""
    if arrow_type is None:
        return form
    if pa.types.is_floating(arrow_type):
        return FLOAT
    if pa.types.is_decimal(arrow_type) and arrow_type.scale >= 0:
        return arrow_type.scale
    if pa.types.is_string(arrow_type) or pa.types.is_large_string(arrow_type):
        return TEXT
    return form


def footer_types(size: int, read_range: Callable[[int, int], bytes]) -> Dict[str, pa.DataType]:
    """
    The column types of a Parquet file from its footer, read with two ranged reads.
    read_range(start, end) returns the bytes from start up to end (not included).
    """
    if size < 12:
        raise ValueError('too short to be Parquet')
    tail = read_range(size - 8, size)
    if len(tail) != 8 or tail[4:] != b'PAR1':
        raise ValueError('no Parquet footer')
    length = int.from_bytes(tail[:4], 'little')
    if length + 8 > size:
        raise ValueError('a footer longer than the file')
    footer = read_range(size - 8 - length, size - 8)
    schema = pq.read_schema(io.BytesIO(b'PAR1' + footer + tail))
    return {field.name: field.type for field in schema}


def decide_forms(
    properties: Optional[Dict],
    enabled: bool,
    file_type: str,
    prefix: str,
    newest_types: Callable[[], Optional[Dict[str, pa.DataType]]],
    logger,
) -> Dict[str, Form]:
    """
    How a stream's exact columns are written in this run. newest_types gives the column
    types of the newest Parquet file under prefix, or None when there is none. A newest file
    that cannot be read keeps every exact column a double for the run, with a warning.
    """
    forms = exact_forms(properties) if enabled else {}
    if not forms or file_type != 'parquet':
        return forms
    try:
        types = newest_types()
    except Exception as error:
        names = ', '.join(sorted(forms))
        logger.warning(
            f'The files already under {prefix} could not be read ({error}): the exact '
            f'columns {names} are written as float64 in this run, as before 0.9.4. Give the '
            'destination read access to the files, or set exact_numbers: false to keep '
            'float64.'
        )
        return {name: FLOAT for name in forms}
    if types is None:
        return forms
    return {name: existing_form(form, types.get(name)) for name, form in forms.items()}


def _number_text(value) -> str:
    if isinstance(value, ExactFloat):
        return value.text
    if isinstance(value, bool):
        return str(value)
    if isinstance(value, (int, Decimal)):
        return str(value)
    if isinstance(value, float):
        return repr(value)
    if isinstance(value, str):
        return value
    return json.dumps(value, default=str)


def _missing(value) -> bool:
    return value is None or (isinstance(value, float) and value != value)


def _scaled(name: str, value, scale: int) -> Decimal:
    if isinstance(value, bool):
        return Decimal(int(value)).quantize(Decimal(1).scaleb(-scale))
    text = _number_text(value)
    with localcontext() as context:
        context.prec = 2 * DECIMAL_DIGITS + 4
        try:
            number = Decimal(text.strip()).quantize(Decimal(1).scaleb(-scale), ROUND_HALF_UP)
        except InvalidOperation:
            number = None
    if number is None or not number.is_finite() or len(number.as_tuple().digits) > DECIMAL_DIGITS:
        raise ValueError(
            f'Column {name}: {text} is no number a decimal({DECIMAL_DIGITS}, {scale}) holds.')
    return number.copy_abs() if number == 0 else number


def exact_frame(df: pd.DataFrame, records: List[Dict], forms: Dict[str, Form],
                file_type: str) -> Dict[str, pa.DataType]:
    """
    Sets df's exact columns, in place, from the records' values: Decimals (Parquet) or their
    digits (CSV) for a scale, the numbers' text without one. Returns the Arrow type of each
    decimal column, for write_parquet.
    """
    decimals = {}
    for name, form in forms.items():
        if form == FLOAT or name not in df:
            continue
        values = [record.get(name) for record in records]
        if form == TEXT:
            column = [None if _missing(v) else _number_text(v) for v in values]
            df[name] = pd.Series(column, index=df.index, dtype='str')
            continue
        column = [None if _missing(v) else _scaled(name, v, form) for v in values]
        if file_type == 'parquet':
            df[name] = pd.Series(column, index=df.index, dtype=object)
            decimals[name] = pa.decimal128(DECIMAL_DIGITS, form)
        else:
            df[name] = pd.Series([None if v is None else format(v, 'f') for v in column],
                                 index=df.index, dtype=object)
    return decimals


def write_parquet(df: pd.DataFrame, buffer, decimals: Dict[str, pa.DataType],
                  **options) -> None:
    """
    df.to_parquet(buffer, **options), with decimal128(38, scale) for the decimal columns.
    pyarrow sizes a decimal's precision to the batch's values, so each file would have its
    own type; a schema passed to to_parquet drops the index's entry from pandas' metadata.
    """
    if not decimals:
        df.to_parquet(buffer, **options)
        return
    table = pa.Table.from_pandas(df, preserve_index=None)
    metadata = dict(table.schema.metadata)
    pandas = json.loads(metadata[b'pandas'])
    for name, arrow_type in decimals.items():
        position = table.schema.get_field_index(name)
        if position < 0:
            continue
        table = table.set_column(position, table.schema.field(position).with_type(arrow_type),
                                 table.column(position).cast(arrow_type))
        for column in pandas['columns']:
            if column['field_name'] == name:
                column['metadata'] = dict(precision=arrow_type.precision, scale=arrow_type.scale)
    metadata[b'pandas'] = json.dumps(pandas).encode()
    # pandas' default compression.
    pq.write_table(table.replace_schema_metadata(metadata), buffer, compression='snappy',
                   **options)

"""
A data integration pipeline's transformer over one stream's Singer lines, as MageML runs it
on its server and as an exported service's Python worker runs it: one implementation.

The source's lines are read in order. RECORD messages go to the transformer in frames of
up to `per_call` records; the rows it returns are written as RECORD messages in their
place, and every other line where it was. The stream's SCHEMA becomes the transformer's
first rows' columns, each keeping its original schema, or the type its values infer (and a
column's `aliases` keep the schema of the column they rename); its key properties and
unique constraints follow renamed columns. Lines before the first rows come out are held,
so the SCHEMA written first is the new one.
"""
import copy
import json
import os
import re
from keyword import iskeyword
from typing import Callable, Dict, List, Optional, Tuple

import pandas as pd

from mage_integrations.sources.constants import COLUMN_TYPE_NULL
from mage_integrations.transformers.utils import convert_data_type, infer_dtypes

TYPE_RECORD = 'RECORD'
TYPE_SCHEMA = 'SCHEMA'

# MageML's column name conventions (mage_ai.data_cleaner), for renamed key columns.
_CAMEL = re.compile(r'^[a-z]+(?:[A-Z][a-z]*)*$')
_CAMEL_COMPONENT = re.compile(r'^[a-z]+')
_PASCAL = re.compile(r'^(?:[A-Z][a-z]*)+$')
_PASCAL_COMPONENT = re.compile(r'[A-Z][a-z]*')
_UPPERCASE = re.compile(r'^[A-Z0-9]+$')
_NON_ALNUM = re.compile(r'[^a-zA-Z\_0-9]')
_CONNECTORS = re.compile(r'[\s\-\.]')
_NUMBER = re.compile(
    r"^\-{0,1}\s*(?:(?:[$€¥₹£]|Rs|CAD){0,1}\s*(?:[0-9]+(?:,[0-9]+)*|[0-9]+){0,1}"
    r"(?:\.[0-9]*){0,1}|(?:[0-9]+(?:,[0-9]+)*|[0-9]+){0,1}(?:\.[0-9]*){0,1}\s*"
    r"(?:[元€$]|CAD){0,1})\s*\%{0,1}$"
)


def clean_column_name(name: str) -> str:
    """mage_ai.data_cleaner.transformer_actions.utils.clean_column_name."""
    if iskeyword(name):
        name = f'{name}_'
    name = name.strip(' \'\"_-')
    name = _CONNECTORS.sub('_', name)
    name = _NON_ALNUM.sub('', name)
    name = _NUMBER.sub(lambda number: f'number_{number.group(0)}', name)
    if iskeyword(name):
        name = f'{name}_'
    if _UPPERCASE.match(name):
        name = name.lower()
    elif _PASCAL.match(name):
        name = '_'.join(_PASCAL_COMPONENT.findall(name))
    elif _CAMEL.match(name):
        components = _CAMEL_COMPONENT.findall(name)
        components += _PASCAL_COMPONENT.findall(name)
        name = '_'.join(components)
    return name.lower()


def records_frame(records: List[Dict]) -> pd.DataFrame:
    """
    A frame of the records. A column of whole numbers with missing values stays whole
    numbers (Int64): pandas makes it float64, and 7 would reach the destination as 7.0.
    """
    frame = pd.DataFrame.from_records(records)
    for column in frame.columns[frame.dtypes == 'float64']:
        values = [record.get(column) for record in records]
        if all(value is None or type(value) is int for value in values):
            frame[column] = pd.array(values, dtype='Int64')
    return frame


def missing_as_none(frame: pd.DataFrame) -> pd.DataFrame:
    """An object copy of the frame with None for every missing value (NaN, NA, NaT)."""
    return frame.astype(object).where(frame.notna(), None)


def _update_col_names(schema: Dict, key: str, columns) -> None:
    names = schema.get(key, [])
    if not names:
        return
    updated = []
    for name in names:
        if name not in columns:
            cleaned = clean_column_name(name)
            if cleaned in columns:
                updated.append(cleaned)
        else:
            updated.append(name)
    schema[key] = updated


def schema_of(schema_original: Dict, frame: pd.DataFrame, aliases: Dict) -> Dict:
    """The stream's SCHEMA message for the transformer's rows."""
    properties_updated = {
        k: dict(type=[COLUMN_TYPE_NULL, convert_data_type(v)])
        for k, v in infer_dtypes(frame).items()
    }
    schema_updated = copy.deepcopy(schema_original)
    properties_original = schema_updated['schema']['properties']
    schema_updated['schema']['properties'] = {
        k: properties_original[k] if k in properties_original else v
        for k, v in properties_updated.items()
    }
    for name in schema_updated['schema']['properties'].keys():
        if name in aliases:
            schema_updated['schema']['properties'][name] = aliases[name]
    columns = schema_updated['schema']['properties'].keys()
    _update_col_names(schema_updated, 'unique_constraints', columns)
    _update_col_names(schema_updated, 'key_properties', columns)
    return schema_updated


def column_aliases(catalog_properties: Dict) -> Dict:
    """`aliases` of the catalog's columns: each alias keeps its column's schema."""
    aliases = {}
    for properties in (catalog_properties or {}).values():
        for alias in (properties or {}).get('aliases', []):
            aliases[alias] = properties
    return aliases


def transform_file(
    path: str,
    call: Callable[[pd.DataFrame], Optional[pd.DataFrame]],
    per_call: int,
    catalog_properties: Dict,
    stream: str,
    log: Callable[[str], None],
) -> Tuple[int, int]:
    """
    Transforms the Singer lines at `path` in place. `call` runs the transformer on a frame
    of records and returns its frame, or None when the block has no transformer function
    (the records pass as they are). Returns the records read and the records written.
    """
    aliases = column_aliases(catalog_properties)
    records_read = 0
    records_transformed = 0
    schema_original = None
    schema_updated = None
    # Lines held until the transformer's first rows give the schema they follow.
    held = []
    # Record messages read since the last call, in order.
    messages = []

    transformed_path = f'{path}.transformed'
    # UTF-8 whatever the locale: the engine and MageML write these lines in UTF-8, and a
    # container with a Latin-1 locale read them as Latin-1.
    with open(path, 'r', encoding='utf-8') as source, \
            open(transformed_path, 'w', encoding='utf-8') as output:

        def write(line: str):
            if schema_updated is None and schema_original is not None:
                held.append(line)
            else:
                output.write(line + '\n')

        def transform():
            nonlocal records_read, records_transformed, schema_updated
            if not messages:
                return
            records_read += len(messages)
            try:
                frame = call(records_frame([m['record'] for m in messages]))
            except Exception as error:
                if per_call > 1:
                    error.add_note(
                        f'This transformer receives up to {per_call} records of stream '
                        f'{stream} in one DataFrame. If it handles one record at a time, set '
                        '"Records per call" to 1 in the block\'s settings '
                        '(configuration.records_per_call).',
                    )
                raise
            if frame is None:
                rows = [m['record'] for m in messages]
            else:
                if schema_updated is None and schema_original is not None and frame.shape[0]:
                    schema_updated = schema_of(schema_original, frame, aliases)
                    for line in held:
                        if json.loads(line).get('type') == TYPE_SCHEMA:
                            line = json.dumps(schema_updated)
                        output.write(line + '\n')
                    held.clear()
                rows = missing_as_none(frame).to_dict('records')

            # The other keys of a record message (stream, time_extracted) come from the first
            # message of the call.
            template = {k: v for k, v in messages[0].items() if k != 'record'}
            messages.clear()
            for row in rows:
                write(json.dumps({**template, 'record': row}))
            records_transformed += len(rows)
            log(f'{records_read} records read, {records_transformed} records written by the '
                'transformer...')

        for line in source:
            line = line.strip() if line else ''
            if len(line) == 0:
                continue
            try:
                data = json.loads(line)
            except json.decoder.JSONDecodeError:
                data = None
            line_type = data.get('type') if isinstance(data, dict) else None

            if TYPE_RECORD == line_type:
                messages.append(data)
                if len(messages) >= per_call:
                    transform()
                continue

            # Records before a STATE or SCHEMA message are written before it.
            transform()
            if TYPE_SCHEMA == line_type:
                if schema_original is None:
                    schema_original = data
                if schema_updated is not None:
                    line = json.dumps(schema_updated)
            write(line)

        transform()
        # No rows came out: the stream keeps the schema it had.
        for line in held:
            output.write(line + '\n')

    os.replace(transformed_path, path)
    return records_read, records_transformed

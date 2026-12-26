"""
A Delta Lake table as a stream's sink, for editor runs (deltalake). Exported services write
with the engine's Delta sink, which takes the same settings.

table is where the table is: s3://lake/events, gs://lake/events,
abfss://container@account.dfs.core.windows.net/events, or a folder. storage_options holds
credentials and endpoints as delta-rs takes them (AWS_REGION, AWS_ENDPOINT_URL, ...).

Each batch is appended in one commit. Messages are JSON objects: fields the table does not
have are left out, columns a message does not have are null, and a list or an object in a
text column is written as its JSON text. With create_table, a missing table is created from
the first batch: integers as long, other numbers as double, booleans, the rest as text;
columns overrides any of them, and partition_by partitions it by columns' values.
"""
import re
from dataclasses import dataclass, field
from typing import Dict, List, Optional

from mage_ai.shared.config import BaseConfig
from mage_ai.streaming.sinks.base import BaseSink
from mage_ai.streaming.sinks.table_rows import (
    arrow_rows,
    check_timestamp_unit,
    inferred_columns,
    object_rows,
)

DECIMAL = re.compile(r'^decimal\(\s*(\d+)\s*,\s*(\d+)\s*\)$')


@dataclass
class DeltaConfig(BaseConfig):
    table: str
    storage_options: Dict = field(default_factory=dict)
    create_table: bool = False
    columns: Dict = field(default_factory=dict)
    partition_by: List[str] = field(default_factory=list)
    rescued_data_column: Optional[str] = None
    schema_evolution: Optional[str] = None
    timestamp_unit: Optional[str] = None


def arrow_type(column: str, text: str):
    """A declared column type: Delta's names, and the aliases the Iceberg sink takes."""
    import pyarrow as pa

    lower = str(text).strip().lower()
    simple = {
        'long': pa.int64, 'bigint': pa.int64, 'integer': pa.int64, 'int': pa.int32,
        'short': pa.int16, 'smallint': pa.int16, 'double': pa.float64, 'float': pa.float32,
        'string': pa.string, 'text': pa.string, 'varchar': pa.string, 'boolean': pa.bool_,
        'bool': pa.bool_, 'date': pa.date32, 'binary': pa.binary,
    }
    if lower in simple:
        return simple[lower]()
    if lower in ('timestamp', 'timestamptz'):
        return pa.timestamp('us', tz='UTC')
    decimal = DECIMAL.match(lower)
    if decimal and 1 <= int(decimal[1]) <= 38 and int(decimal[2]) <= int(decimal[1]):
        return pa.decimal128(int(decimal[1]), int(decimal[2]))
    raise ValueError(
        f'Delta column {column}: {text} is not a type; use long, int, double, float, string, '
        'boolean, date, timestamp, binary, or decimal(10, 2).'
    )


def partition_columns(value) -> List[str]:
    """partition_by as column names; Delta partitions by a column's values."""
    if value is None:
        return []
    items = [value] if isinstance(value, str) else value
    if not isinstance(items, list) or not all(isinstance(i, str) for i in items):
        raise ValueError('Delta partition_by: a list of column names, such as [day].')
    names = [i.strip() for i in items]
    for name in names:
        if '(' in name:
            raise ValueError(
                f"Delta partition_by {name}: Delta partitions by a column's values; write the "
                'value to partition by (a day, a bucket) as a column of the messages.'
            )
    return names


def storage_options(value) -> Dict[str, str]:
    """storage_options as text, as delta-rs takes them."""
    if value is None:
        return {}
    if not isinstance(value, dict):
        raise ValueError(
            'Delta storage_options: a map of option to value, such as {AWS_REGION: us-east-1}.'
        )
    options = {}
    for key, option in value.items():
        if option is None:
            continue
        if isinstance(option, bool):
            options[key] = str(option).lower()
        elif isinstance(option, (str, int, float)):
            options[key] = str(option)
        else:
            raise ValueError(f'Delta storage option {key} is not text.')
    return options


def check_settings(config: Dict) -> None:
    """Raises ValueError for settings the engine's Delta sink refuses."""
    if not str(config.get('table') or '').strip():
        raise ValueError(
            'Delta settings need table: where the table is, such as s3://lake/events, '
            'gs://lake/events, abfss://container@account.dfs.core.windows.net/events or a '
            'folder.'
        )
    storage_options(config.get('storage_options'))
    columns = config.get('columns') or {}
    if not isinstance(columns, dict):
        raise ValueError('Delta columns: a map of column to type.')
    for name, text in columns.items():
        if not isinstance(text, str):
            raise ValueError(f'Delta column {name}: its type is text.')
        arrow_type(name, text)
    partition_columns(config.get('partition_by'))
    check_timestamp_unit(config.get('timestamp_unit'), 'Delta')
    if config.get('schema_evolution') not in (None, 'none', 'add_columns'):
        raise ValueError(
            f'Delta schema_evolution is add_columns or none, not {config["schema_evolution"]}.'
        )
    rescue = config.get('rescued_data_column')
    if rescue is not None and not (isinstance(rescue, str) and rescue.strip()):
        raise ValueError(
            f'Delta rescued_data_column is a column name, such as _rescued_data, not {rescue}.'
        )

# Rescued data (values the table refuses, fields it lacks) is the engine's: the Python
# executor refuses the setting rather than ignore it.
RESCUE_ON_THE_ENGINE = (
    'rescued_data_column runs on the engine: run the stream with the engine '
    '(MAGE_STREAM_RUNTIME unset or engine), or leave the setting out.'
)
EVOLUTION_ON_THE_ENGINE = (
    'schema_evolution runs on the engine: run the stream with the engine '
    '(MAGE_STREAM_RUNTIME unset or engine), or leave the setting out.'
)


class DeltaSink(BaseSink):
    config_class = DeltaConfig

    def init_client(self):
        if self.config.rescued_data_column:
            raise ValueError(RESCUE_ON_THE_ENGINE)
        if self.config.schema_evolution not in (None, 'none'):
            raise ValueError(EVOLUTION_ON_THE_ENGINE)
        check_settings(dict(
            table=self.config.table,
            storage_options=self.config.storage_options,
            columns=self.config.columns,
            partition_by=self.config.partition_by,
            timestamp_unit=self.config.timestamp_unit,
        ))
        self.uri = self.config.table.strip()
        self.options = storage_options(self.config.storage_options)
        self.partition_by = partition_columns(self.config.partition_by)
        self.table = None

    def _open(self, rows: List[Dict]):
        import pyarrow as pa
        from deltalake import DeltaTable

        if self.table is not None:
            return self.table
        if DeltaTable.is_deltatable(self.uri, storage_options=self.options):
            self.table = DeltaTable(self.uri, storage_options=self.options)
            return self.table
        if not self.config.create_table:
            raise ValueError(
                f'Delta table {self.uri} does not exist; create it, or set create_table: true '
                'to create it from the first messages.'
            )
        declared = self.config.columns or {}
        kinds = {'long': pa.int64(), 'double': pa.float64(), 'boolean': pa.bool_(),
                 'string': pa.string()}
        schema = pa.schema([
            pa.field(name, arrow_type(name, declared[name]) if name in declared else kinds[kind])
            for name, kind in inferred_columns(rows, declared, 'Delta').items()
        ])
        for column in self.partition_by:
            if column not in schema.names:
                raise ValueError(
                    f'Delta partition_by {column}: the first messages have no {column}; give '
                    'its type under columns.'
                )
        try:
            self.table = DeltaTable.create(
                self.uri,
                schema=schema,
                partition_by=self.partition_by or None,
                storage_options=self.options,
            )
        except Exception:
            # Another writer made it first.
            if not DeltaTable.is_deltatable(self.uri, storage_options=self.options):
                raise
            self.table = DeltaTable(self.uri, storage_options=self.options)
        return self.table

    def batch_write(self, messages: List[Dict]):
        import pyarrow as pa
        from deltalake import write_deltalake

        rows = object_rows(messages, 'Delta')
        if not rows:
            return
        table = self._open(rows)
        # The table as it is now: another writer may have changed it.
        table.update_incremental()
        schema = pa.schema(table.schema().to_arrow())
        write_deltalake(
            table, arrow_rows(rows, schema, 'Delta', self.config.timestamp_unit), mode='append')
        self._print(f'Appended {len(rows)} rows to {self.uri}.')

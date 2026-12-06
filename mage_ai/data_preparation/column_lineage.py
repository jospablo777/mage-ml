"""
Where each column of a dataset comes from, with what shows it:

- A SQL block: its query, parsed (sqlglot's column lineage). Each output column names the
  columns it is made of, in the blocks it reads (`{{ df_1 }}`) or in database tables;
  `passed` when it is one of them as it is, `derived` when an expression of them.
- A Python, R or Rust block: the data. An output column equal, row for row, to a column of
  the same name in a block it reads (in the same run) was `passed` through; one that differs
  was `changed` (computed, filtered or reordered); one no input has is `new`. Code is not
  read: what the data does not show is not claimed.

Each column has its `basis` (query or data). Both read what the run stored: the published
run's outputs, Parquet, compared in Polars.
"""
import os
import re
from typing import Any, Dict, List, Optional

UPSTREAM = re.compile(r'\{\{\s*df_(\d+)\s*\}\}')
# A template in quotes ('{{ variables("day") }}') is one string: replaced inside its quotes,
# it became ''__mageml_value'' and the query did not parse (I-935).
TEMPLATE = re.compile(r"'\{\{.*?\}\}'|\{\{.*?\}\}|\{%.*?%\}", re.DOTALL)
PLACEHOLDER = '__mageml_upstream_{}'
DIALECTS = dict(bigquery='bigquery', clickhouse='clickhouse', duckdb='duckdb', mysql='mysql',
                postgres='postgres', redshift='redshift', snowflake='snowflake', trino='trino',
                mssql='tsql')
MAX_COLUMNS = 500


def _parquet(pipeline, block_uuid: str, output: str, partition: Optional[str]) -> Optional[str]:
    variable = pipeline.variable_manager.get_variable_object(
        pipeline.uuid, block_uuid, output, partition=partition,
    )
    path = os.path.join(variable.variable_path, 'data.parquet')
    return path if os.path.isfile(path) else None


def _names(path: str) -> List[str]:
    import pyarrow.parquet as pq

    return [n for n in pq.read_schema(path).names if not n.startswith('__index_level_')]


def columns(pipeline, block_uuid: str, output: str, partition: Optional[str],
            max_rows: Optional[int] = None) -> Optional[List[Dict[str, Any]]]:
    """
    Each column of the block's stored output and where it comes from; None without one, or
    when the lineage would read the data (not a SQL block) of more than max_rows rows.
    """
    import pyarrow.parquet as pq

    from mage_ai.data_preparation.models.constants import BlockLanguage

    block = pipeline.get_block(block_uuid)
    path = _parquet(pipeline, block_uuid, output, partition)
    if block is None or path is None:
        return None
    if max_rows is not None and block.language != BlockLanguage.SQL and \
            pq.read_metadata(path).num_rows > max_rows:
        return None
    names = _names(path)[:MAX_COLUMNS]
    upstream = []
    for parent in block.upstream_blocks or []:
        found = _parquet(pipeline, parent.uuid, 'output_0', partition)
        upstream.append((parent.uuid, found))
    if block.language == BlockLanguage.SQL:
        return _from_query(pipeline, block, names, upstream)
    return _from_data(pipeline, path, names, upstream)


def _from_query(pipeline, block, names: List[str], upstream) -> List[Dict[str, Any]]:
    from sqlglot import exp
    from sqlglot.lineage import lineage

    dialect = DIALECTS.get((block.configuration or {}).get('data_provider'))
    query = UPSTREAM.sub(lambda m: PLACEHOLDER.format(m.group(1)), block.content or '')
    # Variables and other template code: a value, so the query parses.
    query = TEMPLATE.sub("'__mageml_value'", query)
    schema = {}
    datasets = {}
    for index, (uuid, path) in enumerate(upstream, start=1):
        datasets[PLACEHOLDER.format(index)] = f'{pipeline.uuid}.{uuid}'
        if path:
            schema[PLACEHOLDER.format(index)] = {n: 'TEXT' for n in _names(path)}
    found = []
    for name in names:
        row = dict(column=name, basis='query', kind='unknown', sources=[])
        try:
            node = lineage(name, query, schema=schema or None, dialect=dialect)
        except Exception:
            found.append(row)
            continue
        expression = node.expression
        if isinstance(expression, exp.Alias):
            expression = expression.this
        row['kind'] = 'passed' if isinstance(expression, exp.Column) else 'derived'
        for leaf in node.walk():
            if leaf.downstream or not isinstance(leaf.source, exp.Table):
                continue
            table = leaf.source
            table_name = '.'.join(p for p in (table.catalog, table.db, table.name) if p)
            source = dict(column=leaf.name.split('.')[-1])
            if table.name in datasets:
                source['dataset'] = datasets[table.name]
            else:
                source['table'] = table_name
            if source not in row['sources']:
                row['sources'].append(source)
        if not row['sources'] and row['kind'] == 'derived':
            row['kind'] = 'computed'
        found.append(row)
    return found


def _from_data(pipeline, path: str, names: List[str], upstream) -> List[Dict[str, Any]]:
    import polars as pl

    output = pl.read_parquet(path, columns=names)
    inputs = []
    for uuid, input_path in upstream:
        if input_path:
            inputs.append((uuid, set(_names(input_path)), input_path))
    found = []
    for name in names:
        row = dict(column=name, basis='data', kind='new', sources=[])
        for uuid, input_names, input_path in inputs:
            if name not in input_names:
                continue
            source = dict(dataset=f'{pipeline.uuid}.{uuid}', column=name)
            column = pl.read_parquet(input_path, columns=[name])[name]
            same = column.len() == output.height and column.dtype == output[name].dtype \
                and column.equals(output[name])
            row['kind'] = 'passed' if same else 'changed'
            row['sources'] = [source]
            if same:
                break
        found.append(row)
    return found

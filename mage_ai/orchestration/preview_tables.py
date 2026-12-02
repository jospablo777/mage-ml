"""
SQL blocks in change previews (ADR-0044): a changed SQL block runs in the warehouse into a
preview schema, never into its own table.

The project's metadata.yaml sets it:

    previews:
      sql: true              # on by default
      schema: mage_preview   # created when missing

A SQL block that runs in a preview writes `<schema>.<its table>_<preview id>`, with
replace, and the blocks after it read that table: a SQL block's `{{ df_1 }}` names it, and
a Python block reads the block's stored output as in any preview. A Python block a SQL
block reads is uploaded to `<schema>.<its table>_<preview id>` too. The tables are kept
with the preview and dropped when it is removed.

PostgreSQL and DuckDB for now. Not run: SQL blocks that run raw SQL or write tables of
their own (CREATE, INSERT), which a preview cannot point elsewhere.
"""
import os
import re
from contextlib import contextmanager
from typing import Any, Dict, Iterator, List, Optional

from mage_ai.data_preparation.models.constants import BlockLanguage

DEFAULT_SCHEMA = 'mage_preview'
PROVIDERS = {'postgres': 'PostgreSQL', 'duckdb': 'DuckDB'}
SCHEMA_NAME = re.compile(r'^[A-Za-z_][A-Za-z0-9_]*$')


class SchemaError(Exception):
    pass


def settings(repo_path: str) -> Dict[str, Any]:
    """The project's `previews` settings: sql (on by default) and schema."""
    from mage_ai.data_preparation.repo_manager import get_repo_config

    found = getattr(get_repo_config(repo_path), 'previews', None) or {}
    schema = str(found.get('schema') or DEFAULT_SCHEMA)
    if not SCHEMA_NAME.match(schema):
        raise SchemaError(f'previews.schema {schema!r} in metadata.yaml: letters, digits and _, '
                          'not starting with a digit.')
    return dict(sql=found.get('sql', True) is not False, schema=schema)


def not_run_reason(block, sql_on: bool) -> Optional[str]:
    """Why a SQL block does not run in a preview; None when it does (or is not SQL)."""
    from mage_ai.data_preparation.models.block.sql.utils.statements import (
        has_create_or_insert_statement,
    )

    if block.language != BlockLanguage.SQL:
        return None
    if not sql_on:
        return 'is SQL, and previews of SQL blocks are off (previews.sql in metadata.yaml)'
    configuration = block.configuration or {}
    provider = configuration.get('data_provider')
    if provider not in PROVIDERS:
        return (f'is SQL on {provider}; previews run SQL blocks on '
                f'{" and ".join(PROVIDERS.values())} for now')
    if configuration.get('use_raw_sql'):
        return 'runs raw SQL, which a preview cannot point at its own tables'
    if has_create_or_insert_statement(block.content or ''):
        return 'writes tables of its own (CREATE or INSERT), which a preview cannot point ' \
            'elsewhere'
    return None


def _key(configuration: Dict[str, Any]) -> tuple:
    return (configuration.get('data_provider'), configuration.get('data_provider_profile'),
            configuration.get('data_provider_database'))


@contextmanager
def redirected(pipeline, sql_blocks: List, preview_id: str, schema: str
               ) -> Iterator[List[Dict[str, Any]]]:
    """
    While inside, the SQL blocks (and the non-SQL blocks they read) write to tables of the
    preview in `schema`; yields the tables, which the preview keeps. Their settings are
    restored on the way out.
    """
    saved = {}
    tables: List[Dict[str, Any]] = []

    def point(block, configuration: Dict[str, Any]) -> None:
        saved.setdefault(block.uuid, block.configuration)
        own = dict(own_schema=(block.configuration or {}).get('data_provider_schema'),
                   own_table=block.table_name)
        table = f'{block.table_name}_{preview_id}'
        block.configuration = dict(
            block.configuration or {}, data_provider_schema=schema, data_provider_table=table,
        )
        tables.append(dict(
            block_uuid=block.uuid, data_provider=configuration.get('data_provider'),
            data_provider_profile=configuration.get('data_provider_profile'),
            data_provider_database=configuration.get('data_provider_database'),
            schema=schema, table=table,
            # A SQL block's own table (or view), which the preview's is compared with.
            **(own if block.language == BlockLanguage.SQL else {}),
        ))

    try:
        for block in sql_blocks:
            configuration = dict(block.configuration or {})
            for upstream in block.upstream_blocks or []:
                if upstream.language != BlockLanguage.SQL and upstream.uuid not in saved:
                    # Uploaded into the SQL block's schema under its own table name.
                    point(upstream, configuration)
            point(block, configuration)
            block.configuration['export_write_policy'] = 'replace'
        yield tables
    finally:
        for block in list(sql_blocks) + [
            u for b in sql_blocks for u in (b.upstream_blocks or [])
        ]:
            if block.uuid in saved:
                block.configuration = saved[block.uuid]


def _connection(repo_path: str, table: Dict[str, Any]):
    from mage_ai.io.config import ConfigFileLoader

    config = ConfigFileLoader(os.path.join(repo_path, 'io_config.yaml'),
                              table.get('data_provider_profile') or 'default')
    if table['data_provider'] == 'postgres':
        from mage_ai.io.postgres import Postgres

        return Postgres.with_config(config)
    from mage_ai.io.duckdb import DuckDB

    return DuckDB.with_config(config)


def _run(loader, provider: str, statement: str) -> None:
    if provider == 'postgres':
        with loader.conn.cursor() as cursor:
            cursor.execute(statement)
        loader.conn.commit()
    else:
        loader.conn.execute(statement)


def _quoted(name: str) -> str:
    return '"' + str(name).replace('"', '""') + '"'


def ensure_schema(repo_path: str, block, schema: str) -> None:
    """Creates the preview schema where the block writes, when it is missing."""
    configuration = block.configuration or {}
    target = dict(data_provider=configuration.get('data_provider'),
                  data_provider_profile=configuration.get('data_provider_profile'))
    try:
        with _connection(repo_path, target) as loader:
            _run(loader, target['data_provider'],
                 f'CREATE SCHEMA IF NOT EXISTS {_quoted(schema)}')
    except Exception as error:
        first = str(error).strip().splitlines()[0] if str(error).strip() else type(error).__name__
        raise SchemaError(
            f'cannot create the preview schema {schema} with the profile '
            f"{target['data_provider_profile'] or 'default'} ({first}). Create it, or grant "
            f'CREATE on the database, or set previews.schema in metadata.yaml to a schema '
            f'the profile can write.'
        ) from None


def write_parquet(repo_path: str, table: Dict[str, Any], schema: Optional[str], name: str,
                  path: str) -> bool:
    """
    The relation's rows (all of them) as a Parquet file at path; False when it does not
    exist. schema None: the profile's default.
    """
    with _connection(repo_path, table) as loader:
        schema = schema or loader.default_schema()
        relation = f'{_quoted(schema)}.{_quoted(name)}'
        if table['data_provider'] == 'duckdb':
            if not loader.relation_type(schema, name):
                return False
            target = path.replace("'", "''")
            loader.conn.execute(f"COPY (SELECT * FROM {relation}) TO '{target}' "
                                '(FORMAT parquet)')
            return True
        import pyarrow as pa
        import pyarrow.parquet as pq

        with loader.conn.cursor() as cursor:
            cursor.execute('SELECT to_regclass(%s)', (f'{relation}',))
            if cursor.fetchone()[0] is None:
                return False
        frame = loader.load(f'SELECT * FROM {relation}', verbose=False)
        pq.write_table(pa.Table.from_pandas(frame, preserve_index=False), path)
        return True


def drop(repo_path: str, tables: List[Dict[str, Any]]) -> List[str]:
    """Drops the preview's tables; the ones it could not drop, with why."""
    failed = []
    by_connection: Dict[tuple, List[Dict[str, Any]]] = {}
    for table in tables:
        by_connection.setdefault(_key(table), []).append(table)
    for group in by_connection.values():
        try:
            with _connection(repo_path, group[0]) as loader:
                for table in group:
                    try:
                        _run(loader, table['data_provider'],
                             f"DROP TABLE IF EXISTS {_quoted(table['schema'])}."
                             f"{_quoted(table['table'])}")
                    except Exception as error:
                        failed.append(f"{table['schema']}.{table['table']}: {error}")
        except Exception as error:
            failed.extend(f"{t['schema']}.{t['table']}: {error}" for t in group)
    return failed

from typing import Dict, List

from mage_ai.data_preparation.models.block.sql.utils.shared import (
    create_upstream_block_tables as create_upstream_block_tables_orig,
)
from mage_ai.data_preparation.models.block.sql.utils.shared import interpolate_input
from mage_ai.io.config import ConfigKey


def create_upstream_block_tables(
    loader,
    block,
    cascade_on_drop: bool = False,
    configuration: Dict = None,
    execution_partition: str = None,
    cache_upstream_dbt_models: bool = False,
    query: str = None,
    dynamic_block_index: int = None,
    dynamic_upstream_block_uuids: List[str] = None,
    variables: Dict = None,
    schema_name: str = None,
):
    """
    Uploads the outputs of the non-SQL blocks the block reads into the block's schema
    (schema_name: its data_provider_schema, or the database's default), where
    interpolate_input_data names them (I-643: they went to the default schema, and a block
    in another schema could not read them or its SQL upstream's table).
    """
    create_upstream_block_tables_orig(
        loader,
        block,
        cascade_on_drop,
        configuration,
        execution_partition,
        cache_upstream_dbt_models,
        cache_keys=[
            ConfigKey.DUCKDB_DATABASE,
            ConfigKey.DUCKDB_SCHEMA,
        ],
        schema_name=schema_name,
        query=query,
        dynamic_block_index=dynamic_block_index,
        dynamic_upstream_block_uuids=dynamic_upstream_block_uuids,
        variables=variables,
    )


def interpolate_input_data(
    block,
    query: str,
    dynamic_block_index: int = None,
    dynamic_upstream_block_uuids: List[str] = None,
    default_schema: str = None,
):
    """{{ df_N }} as the upstream's table with its schema: a SQL block's own schema, an
    uploaded output's the block's (default_schema without one)."""
    return interpolate_input(
        block,
        query,
        lambda db, schema, tn: f'{schema}.{tn}' if schema else tn,
        get_schema=lambda _: default_schema,
        dynamic_block_index=dynamic_block_index,
        dynamic_upstream_block_uuids=dynamic_upstream_block_uuids,
    )

"""
Every hard DuckDB type a SQL block can return, through the editor's run, the preview, CSV
download, a Python block after it and a scheduled run (Q0/Q1; docs/guides/blocks/
block-outputs.mdx).
"""
import os
import uuid

import pytest

from integration_tests.workers.test_worker_pipelines import pipeline_of

SQL_VALUES = {
    'decimal': "SELECT 1.10::DECIMAL(12, 2) AS d UNION ALL SELECT NULL",
    'decimal_38': "SELECT 12345678901234567890123456789012.123456::DECIMAL(38, 6) AS d",
    'hugeint': "SELECT 170141183460469231731687303715884105727::HUGEINT AS h",
    'ubigint': "SELECT 18446744073709551615::UBIGINT AS u",
    'interval': "SELECT INTERVAL 3 DAY + INTERVAL 2 HOUR AS i",
    'list': "SELECT [1, 2, NULL] AS l UNION ALL SELECT NULL",
    'struct': "SELECT {'x': 1, 'y': 'a'} AS s",
    'map': "SELECT MAP {'a': 1, 'b': 2} AS m",
    'nested': "SELECT [{'x': [1, 2]}, {'x': []}] AS n",
    'blob': "SELECT '\\xFF\\x00abc'::BLOB AS b",
    'uuid': "SELECT uuid() AS u",
    'timestamptz': "SELECT TIMESTAMPTZ '2026-01-02 10:00:00-06' AS t",
    'time': "SELECT TIME '10:30:00' AS t",
    'far_timestamp': "SELECT TIMESTAMP '2900-01-01' AS t UNION ALL SELECT TIMESTAMP '1400-01-01'",
    'enum': "SELECT 'a'::ENUM('a', 'b') AS e",
    'json': "SELECT '{\"a\": [1, 2]}'::JSON AS j",
    'nan_inf': "SELECT 'nan'::DOUBLE AS f UNION ALL SELECT 'inf'::DOUBLE",
    'bit': "SELECT '1010'::BIT AS b",
    'union': "SELECT union_value(num := 2)::UNION(num INTEGER, str VARCHAR) AS u",
    'repeated_names': "SELECT 1 AS a, 2 AS a",
    'empty': "SELECT 1 AS a WHERE FALSE",
    'odd_names': 'SELECT 1 AS "año ñ", 2 AS "a b"',
    'wide': "SELECT " + ", ".join(f"{i} AS c{i}" for i in range(1500)),
}

SAME = '''
@transformer
def same(data, *args, **kwargs):
    return data
'''


@pytest.fixture(scope='module')
def profile(mage_project):
    path = os.path.join(mage_project, 'io_config.yaml')
    previous = open(path).read() if os.path.exists(path) else None
    name = f'outputs_{uuid.uuid4().hex[:6]}'
    with open(path, 'a') as file:
        file.write(f'\n{name}:\n  DUCKDB_DATABASE: {name}.duckdb\n')
    yield name
    if previous is None:
        os.remove(path)
    else:
        with open(path, 'w') as file:
            file.write(previous)


@pytest.mark.parametrize('name', list(SQL_VALUES))
def test_a_sql_output_takes_every_path(mage_project, profile, name):
    from mage_ai.data_preparation.models.block import Block
    from mage_ai.data_preparation.models.pipeline import Pipeline
    from mage_ai.data_preparation.models.variables.constants import VariableType
    from mage_ai.orchestration import fusion, fusion_verify
    from mage_ai.orchestration.db.models.schedules import PipelineRun
    from mage_ai.shared.dates import utc_now

    pipeline = pipeline_of(mage_project, [('next', 'transformer', None, SAME)])
    try:
        sql = Block.create(
            f'{pipeline.uuid}_load', 'data_loader', mage_project, pipeline=pipeline,
            language='sql', configuration=dict(
                data_provider='duckdb', data_provider_profile=profile,
                data_provider_schema='main', export_write_policy='replace'),
        )
        with open(sql.file_path, 'w') as file:
            file.write(SQL_VALUES[name])
        pipeline = Pipeline.get(pipeline.uuid, repo_path=mage_project)
        after = next(b for b in pipeline.blocks_by_uuid.values() if b.language == 'python')
        pipeline.update_block(after, upstream_block_uuids=[sql.uuid])
        pipeline = Pipeline.get(pipeline.uuid, repo_path=mage_project)
        sql = pipeline.get_block(sql.uuid)
        after = pipeline.get_block(after.uuid)

        sql.execute_sync(from_notebook=True)
        for output in sql.get_outputs(sample_count=10):
            assert 'could not be shown' not in str(output.get('text_data') or ''), output
        sql.get_outputs(csv_lines_only=True, sample=False, variable_type=VariableType.DATAFRAME)
        after.execute_sync(from_notebook=True)
        after.get_outputs(sample_count=10)

        run = fusion_verify.run_in_process(
            fusion_verify._create_run(pipeline, fusion.BLOCK_FUSION_OFF, {}, utc_now()),
            log=lambda text: None,
        )
        assert run.status == PipelineRun.PipelineRunStatus.COMPLETED, [
            (b.block_uuid, b.status) for b in run.block_runs]
    finally:
        pipeline.delete()

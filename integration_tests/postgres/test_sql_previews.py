"""
Change previews of PostgreSQL SQL blocks (ADR-0044): a changed SQL block runs into the
preview schema, created when missing, the SQL block after it reads the preview's table,
each is compared with its own table (or view) as it is now, and the tables go with the
preview. A role that cannot create the schema gets a message that says what to do.
"""
import uuid
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from integration_tests.postgres.test_sql_block_matrix import (
    PG,
    block_uuid,
    build,
    execute,
    query,
)
from integration_tests.postgres.test_sql_chains import completed, table

REPLACE = dict(PG, export_write_policy='replace')


def pipeline_of(project):
    return build(project, [
        dict(uuid='load', type='data_loader', language='sql', config=REPLACE,
             code='SELECT n AS id, n * 10 AS value FROM generate_series(0, 4) AS n'),
        dict(uuid='double', type='transformer', language='sql', config=REPLACE,
             upstream=['load'], code='SELECT id, value * 2 AS double FROM {{ df_1 }}'),
        dict(uuid='total', type='transformer', language='sql', config=REPLACE,
             upstream=['double'], code='SELECT sum(double) AS total FROM {{ df_1 }}'),
    ])


@pytest.fixture
def preview_schema(pg):
    name = f'preview_{uuid.uuid4().hex[:10]}'
    yield name
    execute(pg, f'DROP SCHEMA IF EXISTS {name} CASCADE')


def test_a_changed_sql_block_previews_into_its_own_schema_and_leaves_the_tables_alone(
    mage_project, pg, profile_schema, preview_schema,
):
    from mage_ai.data_preparation.models.pipeline import Pipeline
    from mage_ai.orchestration import preview_tables, previews

    from mage_ai.orchestration.fusion_verify import run_in_process
    from mage_ai.orchestration.triggers.api import trigger_pipeline

    uuid_ = pipeline_of(mage_project)
    completed(run_in_process(trigger_pipeline(uuid_, variables={}), log=lambda _: None))
    double = Pipeline.get(uuid_).get_block(block_uuid(uuid_, 'double'))
    with open(double.file_path, 'w') as file:
        file.write('SELECT id, value * 3 AS double FROM {{ df_1 }} WHERE id < 4\n')

    with patch.object(preview_tables, 'settings',
                      return_value=dict(sql=True, schema=preview_schema)):
        pipeline = Pipeline.get(uuid_)
        created = previews.create(pipeline)
        preview = previews.run(Pipeline.get(uuid_), created['id'], log=lambda _: None)

    assert preview['state'] == 'done', preview.get('error')
    rows = {r['block_uuid']: r for r in preview['blocks']}
    pid = preview['id']
    for name in ('double', 'total'):
        row = rows[block_uuid(uuid_, name)]
        assert row['status'] == 'previewed', row.get('error')
    diff = rows[block_uuid(uuid_, 'double')]['outputs']['table']['diff']
    assert (diff['removed'], diff['changed'], diff['unchanged']) == (1, 3, 1)
    total_table = table(uuid_, 'total')
    # 0 + 30 + 60 + 90 in the preview; the block's own table keeps the run's 200.
    assert query(pg, f'SELECT total FROM {preview_schema}.{total_table}_{pid}')[0][0] == 180
    assert query(pg, f'SELECT total FROM {profile_schema}.{total_table}')[0][0] == 200

    with patch.object(previews, 'KEEP', 0):
        previews._prune(Pipeline.get(uuid_))
    assert query(pg, 'SELECT count(*) FROM pg_tables WHERE schemaname = %s',
                 (preview_schema,))[0][0] == 0


def test_a_role_that_cannot_create_the_schema_is_told_what_to_do(
    mage_project, pg, profile_schema, preview_schema, monkeypatch,
):
    from mage_ai.orchestration import preview_tables

    role = f'limited_{uuid.uuid4().hex[:8]}'
    password = uuid.uuid4().hex
    execute(pg, f"CREATE ROLE {role} LOGIN PASSWORD '{password}'")
    try:
        monkeypatch.setenv('MAGE_TEST_LIMITED_USER', role)
        monkeypatch.setenv('MAGE_TEST_LIMITED_PASSWORD', password)
        block = SimpleNamespace(configuration=dict(
            data_provider='postgres', data_provider_profile='preview_limited'))
        with pytest.raises(preview_tables.SchemaError) as caught:
            preview_tables.ensure_schema(mage_project, block, preview_schema)
        message = str(caught.value)
        assert f'cannot create the preview schema {preview_schema} with the profile ' \
            'preview_limited (permission denied' in message
        assert 'set previews.schema in metadata.yaml' in message
    finally:
        execute(pg, f'DROP ROLE {role}')

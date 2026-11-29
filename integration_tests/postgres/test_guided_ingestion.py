"""
Guided ingestion (ADR-0045) against a real server: the source's checks and tables with
their keys, a destination that can be written, a sample, and the pipeline it creates, which
keeps the passwords as secrets and exports as a mirror with an initial copy.
"""
import json

from mage_ai.data_preparation import ingestion


def connection(postgres_settings, **extra):
    return dict(
        host=postgres_settings['host'], port=postgres_settings['port'],
        database=postgres_settings['dbname'], user=postgres_settings['user'],
        password=postgres_settings['password'], sslmode='disable', **extra,
    )


def test_checks_tables_sample_and_the_pipeline_it_creates(
    mage_project, postgres_settings, pg, schema, tmp_path, monkeypatch, request,
):
    from mage_ai.pipeline_services import export

    # The secrets' key goes in a data folder of the test's, not the checkout.
    monkeypatch.setenv('MAGE_DATA_DIR', str(tmp_path / 'mage_data'))

    with pg.cursor() as cursor:
        cursor.execute(f'''
            CREATE TABLE {schema}.orders (id integer PRIMARY KEY, item text);
            CREATE TABLE {schema}.lines (order_id integer, line integer, qty integer,
                                         PRIMARY KEY (order_id, line));
            CREATE TABLE {schema}.notes (body text);
            CREATE TABLE {schema}.audit (id integer PRIMARY KEY);
            ALTER TABLE {schema}.audit REPLICA IDENTITY NOTHING;
            CREATE SCHEMA {schema}_other;
            CREATE TABLE {schema}_other.orders (id integer PRIMARY KEY);
            INSERT INTO {schema}.orders VALUES (1, 'tea'), (2, 'cake');
        ''')
    pg.commit()

    def drop_other():
        pg.rollback()
        with pg.cursor() as cursor:
            cursor.execute(f'DROP SCHEMA IF EXISTS {schema}_other CASCADE')
        pg.commit()

    request.addfinalizer(drop_other)
    source = connection(postgres_settings)

    found = ingestion.check_source(source)
    assert found['ready'], found['checks']
    tables = {t['table']: t for t in found['tables'] if t['table'].startswith(schema)}
    assert tables[f'{schema}.orders']['key'] == ['id']
    assert tables[f'{schema}.lines']['key'] == ['order_id', 'line']
    assert tables[f'{schema}.notes']['key'] == []
    assert tables[f'{schema}.notes']['blocked'].startswith('no primary key')
    assert tables[f'{schema}.orders']['blocked'] is None
    # Published, a table without a replica identity fails its updates on the source.
    assert 'REPLICA IDENTITY NOTHING' in tables[f'{schema}.audit']['blocked']

    assert ingestion.check_destination(source, f'{schema}_copy')['ready']
    rows = ingestion.sample(source, f'{schema}.orders')
    assert rows['columns'] == ['id', 'item'] and sorted(rows['rows']) == [['1', 'tea'],
                                                                          ['2', 'cake']]

    keyed = [tables[f'{schema}.orders'], tables[f'{schema}.lines']]
    try:
        ingestion.create(mage_project, 'nope', source, source, [tables[f'{schema}.notes']])
        raise AssertionError('a table without a key was accepted')
    except ingestion.IngestionError as error:
        assert 'has no key' in str(error)

    # The request's keys are not trusted: the source's identity refuses the table.
    for chosen, message in [
        ([dict(tables[f'{schema}.audit'], blocked=None)], 'REPLICA IDENTITY NOTHING'),
        ([dict(table=f'{schema}.missing', key=['id'])], 'is not a table of the source'),
        ([tables[f'{schema}.orders'], dict(table=f'{schema}_other.orders', key=['id'])],
         'would both be written to the table orders'),
    ]:
        try:
            ingestion.create(mage_project, 'nope', source, source, chosen)
            raise AssertionError(f'{chosen} was accepted')
        except ingestion.IngestionError as error:
            assert message in str(error), error

    created = ingestion.create(
        mage_project, f'sync_{schema}', source, source, keyed, deletes='soft',
        schema=f'{schema}_copy', prefix='copy_',
    )
    assert any('_mage_deleted_at' in line for line in created['review'])
    assert created['blocks'] == [
        dict(uuid=f'sync_{schema}_source', type='data_loader'),
        dict(uuid=f'sync_{schema}_copy', type='data_exporter'),
    ]
    from mage_ai.data_preparation.models.pipeline import Pipeline

    pipeline = Pipeline.get(created['pipeline_uuid'], repo_path=mage_project)
    try:
        files = ''.join(
            open(block.file_path).read() for block in pipeline.blocks_by_uuid.values()
        )
        passwords = [line for line in files.splitlines() if line.startswith('password:')]
        assert len(passwords) == 2 and all('mage_secret_var' in p for p in passwords), passwords
        captured = export.capture(mage_project, [pipeline.uuid])
        stream = captured.manifest['pipelines'][0]['stream']
        assert stream['source']['config']['snapshot'] == 'initial'
        sink = stream['sinks'][0]['config']
        assert sink['table'] == 'copy_{_mage_table}'
        assert sink['mirror'] == dict(key=dict(orders=['id'], lines=['order_id', 'line']),
                                      deletes='soft')
        assert json.dumps(sink['password']).count('$parts') == 1
    finally:
        pipeline.delete()


def test_tables_are_added_to_a_sync_and_exported_with_their_keys(
    mage_project, postgres_settings, pg, schema, tmp_path, monkeypatch,
):
    from mage_ai.data_preparation.models.pipeline import Pipeline
    from mage_ai.pipeline_services import export

    monkeypatch.setenv('MAGE_DATA_DIR', str(tmp_path / 'mage_data'))
    with pg.cursor() as cursor:
        cursor.execute(f'''
            CREATE TABLE {schema}.orders (id integer PRIMARY KEY, item text);
            CREATE TABLE {schema}.lines (order_id integer, line integer, qty integer,
                                         PRIMARY KEY (order_id, line));
            CREATE TABLE {schema}.notes (body text);
        ''')
    pg.commit()
    source = connection(postgres_settings)
    tables = {t['table']: t for t in ingestion.check_source(source)['tables']}
    created = ingestion.create(mage_project, f'add_{schema}', source, source,
                               [tables[f'{schema}.orders']], schema=f'{schema}_copy',
                               prefix='copy_')
    pipeline_uuid = created['pipeline_uuid']
    try:
        listed = [s for s in ingestion.syncs(mage_project) if s['pipeline_uuid'] == pipeline_uuid]
        assert listed == [dict(
            pipeline_uuid=pipeline_uuid, kind='postgres', destination='postgres',
            source=f"{postgres_settings['host']}:{postgres_settings['port']}/"
                   f"{postgres_settings['dbname']}",
            tables=[f'{schema}.orders'],
        )]
        found = ingestion.sync_tables(mage_project, pipeline_uuid)['tables']
        found = {t['table']: t for t in found}
        assert found[f'{schema}.orders']['synced'] is True
        assert found[f'{schema}.lines']['synced'] is False

        for chosen, message in [
            ([f'{schema}.orders'], 'a table the sync does not have yet'),
            ([f'{schema}.notes'], 'no primary key'),
            ([f'{schema}.missing'], 'is not a table of the source'),
        ]:
            try:
                ingestion.add_tables(mage_project, pipeline_uuid, chosen)
                raise AssertionError(f'{chosen} was accepted')
            except ingestion.IngestionError as error:
                assert message in str(error), error

        added = ingestion.add_tables(mage_project, pipeline_uuid, [f'{schema}.lines'])
        assert added['added'] == [f'{schema}.lines']
        assert added['review'][0].startswith(f'Adds {schema}.lines: the next start copies')
        assert "publication" in added['review'][1]
        assert any(f'{schema}_copy.copy_<table>' in line for line in added['review'])

        pipeline = Pipeline.get(pipeline_uuid, repo_path=mage_project)
        stream = export.capture(mage_project, [pipeline_uuid]).manifest['pipelines'][0]['stream']
        assert stream['source']['config']['tables'] == [f'{schema}.orders', f'{schema}.lines']
        assert stream['sinks'][0]['config']['mirror'] == dict(
            key=dict(orders=['id'], lines=['order_id', 'line']), deletes='delete',
        )
        # Taken out again: the source no longer names it and the sink drops its key.
        for chosen, message in [
            ([f'{schema}.notes'], 'is not a table of the sync'),
            ([f'{schema}.orders', f'{schema}.lines'], 'keeps at least one table'),
        ]:
            try:
                ingestion.remove_tables(mage_project, pipeline_uuid, chosen)
                raise AssertionError(f'{chosen} was taken out')
            except ingestion.IngestionError as error:
                assert message in str(error), error
        removed = ingestion.remove_tables(mage_project, pipeline_uuid, [f'{schema}.lines'])
        assert removed['removed'] == [f'{schema}.lines']
        assert 'copied again' in removed['review'][1]
        stream = export.capture(mage_project, [pipeline_uuid]).manifest['pipelines'][0]['stream']
        assert stream['source']['config']['tables'] == [f'{schema}.orders']
        assert stream['sinks'][0]['config']['mirror'] == dict(
            key=dict(orders=['id']), deletes='delete',
        )
        assert [s['tables'] for s in ingestion.syncs(mage_project)
                if s['pipeline_uuid'] == pipeline_uuid] == [[f'{schema}.orders']]
        ingestion.add_tables(mage_project, pipeline_uuid, [f'{schema}.lines'])

        # The password stays a secret's template in the block.
        source_file = open(pipeline.blocks_by_uuid[f'{pipeline_uuid}_source'].file_path).read()
        passwords = [line for line in source_file.splitlines() if line.startswith('password:')]
        assert len(passwords) == 1 and 'mage_secret_var' in passwords[0], passwords
    finally:
        Pipeline.get(pipeline_uuid, repo_path=mage_project).delete()

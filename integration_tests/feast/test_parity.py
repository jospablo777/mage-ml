"""
Feature-store parity with Feast's own SDK, in a Python worker with Feast: the registry of
a repository with a file registry (made here) and of the compose Feast's SQL registry in
PostgreSQL, a feature service's signature and what changed since one was saved, and
online values against the offline store.
"""
import json
import os
import shutil
import subprocess
import textwrap
from pathlib import Path

import pytest

from integration_tests.workers.test_worker_pipelines import write_worker

pytestmark = pytest.mark.skipif(shutil.which('uv') is None, reason='uv is not installed')

# The compose Feast's version, with its PostgreSQL registry and stores. It keeps dill 0.3,
# which can't save an on demand view's function on Python 3.14 (Feast 0.67 allows dill 0.4).
FEAST = ['feast[postgres]==0.66.0', 'pandas>=2.2,<3', 'pyarrow']
FEAST_PYTHON = '>=3.12,<3.14'
COMPOSE_REPO = Path(__file__).parents[1] / 'services' / 'feast' / 'feature_repo'

DEFINITIONS = '''
from datetime import timedelta

from feast import Entity, FeatureService, FeatureView, Field, FileSource
from feast.on_demand_feature_view import on_demand_feature_view
from feast.types import Float64, Int64

driver = Entity(name='driver', join_keys=['driver_id'])
stats = FileSource(path='{data}', timestamp_field='event_timestamp')
driver_stats = FeatureView(
    name='driver_stats', entities=[driver], ttl=timedelta(days={ttl_days}),
    schema=[Field(name='trips', dtype={trips_type}), Field(name='rating', dtype=Float64)],
    source=stats,
)
driver_model = FeatureService(name='driver_model', features=[driver_stats])


@on_demand_feature_view(sources=[driver_stats], schema=[Field(name='scaled', dtype=Float64)])
def rating_scaled(inputs):
    return (inputs[['rating']] * 2).rename(columns=dict(rating='scaled'))


# The service lists the on demand view and not the rating it reads.
scaled_model = FeatureService(name='scaled_model', features=[driver_stats[['trips']],
                                                            rating_scaled])
'''


def definitions(data, trips_type='Int64', ttl_days=3650) -> str:
    """The repository's definitions; every placeholder has a default, so a caller that
    changes one thing names only that."""
    return DEFINITIONS.format(data=data, trips_type=trips_type, ttl_days=ttl_days)


SETUP = '''
import importlib.util
import sys
from datetime import datetime, timezone

import pandas as pd
from feast import FeatureStore

repo, data, action = sys.argv[1], sys.argv[2], sys.argv[3]
store = FeatureStore(repo_path=repo)
if action == 'apply':
    pd.DataFrame({
        'driver_id': [1, 2, 1],
        'trips': [10, 20, 11],
        'rating': [4.5, 3.9, 4.6],
        'event_timestamp': pd.to_datetime(
            ['2026-11-17 10:00', '2026-11-17 10:00', '2026-11-17 12:00'], utc=True),
    }).to_parquet(data)
    spec = importlib.util.spec_from_file_location('definitions', f'{repo}/definitions.py')
    definitions = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(definitions)
    store.apply([definitions.driver, definitions.driver_stats, definitions.driver_model,
                 definitions.rating_scaled, definitions.scaled_model])
    store.materialize(start_date=datetime(2026, 11, 16, tzinfo=timezone.utc),
                      end_date=datetime(2026, 11, 18, tzinfo=timezone.utc))
elif action == 'skew':
    # Driver 2 online only: as if a push reached the online store and not the offline one.
    store.write_to_online_store('driver_stats', pd.DataFrame({
        'driver_id': [2], 'trips': [99], 'rating': [3.9],
        'event_timestamp': pd.to_datetime(['2026-11-17 13:00'], utc=True),
    }))
'''


@pytest.fixture(scope='module')
def feast_project(mage_project, tmp_path_factory):
    """The project with a Python worker that has the compose Feast's version."""
    from mage_ai.data_preparation import environments

    previous = os.environ.get(environments.ENVIRONMENTS_DIR_ENV)
    os.environ[environments.ENVIRONMENTS_DIR_ENV] = str(tmp_path_factory.mktemp('prepared'))
    folder = Path(mage_project, environments.WORKERS_DIR, 'feast_parity')
    write_worker(folder, 'feast_parity', FEAST_PYTHON, FEAST)
    worker = environments.named_workers(mage_project)[environments.normalized_alias('feast_parity')]
    environments.prepare(worker, log=lambda _: None)
    yield mage_project, worker
    shutil.rmtree(folder, ignore_errors=True)
    if previous is None:
        os.environ.pop(environments.ENVIRONMENTS_DIR_ENV, None)
    else:
        os.environ[environments.ENVIRONMENTS_DIR_ENV] = previous


def file_repo(tmp_path, worker, trips_type='Int64', ttl_days=3650):
    from mage_ai.data_preparation import environments

    repo = tmp_path / 'feature_repo'
    repo.mkdir(exist_ok=True)
    data = repo / 'stats.parquet'
    (repo / 'feature_store.yaml').write_text(textwrap.dedent(f'''
        project: shop
        registry: {repo}/registry.db
        provider: local
        online_store:
          type: sqlite
          path: {repo}/online.db
        entity_key_serialization_version: 3
    '''))
    (repo / 'definitions.py').write_text(definitions(data, trips_type, ttl_days))
    (repo / 'setup_repo.py').write_text(SETUP)
    python = str(environments.ensure(worker, log=lambda _: None))

    def act(action):
        done = subprocess.run(
            [python, str(repo / 'setup_repo.py'), str(repo), str(data), action],
            capture_output=True, text=True, cwd=repo)
        assert done.returncode == 0, done.stderr

    act('apply')
    return repo, act


def test_a_file_registry_reads_signs_compares_and_finds_skew(feast_project, tmp_path):
    from mage_ai.feature_stores import parity

    project, worker = feast_project
    repo, act = file_repo(tmp_path, worker)
    found = parity.registry(project, str(repo), worker.alias)
    assert found['project'] == 'shop'
    assert [f['name'] for f in found['feature_views'][0]['features']] == ['trips', 'rating']
    assert found['feature_services'][0]['projections'][0]['features'] == ['trips', 'rating']
    # The digest is the registry's, not the moment's.
    assert parity.registry(project, str(repo), worker.alias)['digest'] == found['digest']

    trained = parity.signature(found, 'driver_model')
    assert [f['ref'] for f in trained['features']] == [
        'driver_stats:trips', 'driver_stats:rating']
    assert trained['entities'] == {'driver_id': 'Int64'}

    # Materialized: online and offline agree.
    rows = [dict(driver_id=1), dict(driver_id=2)]
    result = parity.skew(project, 'driver_model', rows, str(repo), worker.alias)
    assert result['same'], result['diff']

    # A write to the online store alone is serving skew.
    act('skew')
    result = parity.skew(project, 'driver_model', rows, str(repo), worker.alias)
    assert not result['same']
    assert (result['diff']['changed'], result['diff']['unchanged']) == (1, 1)
    assert result['diff']['columns'] == {'driver_stats__trips': 1}

    # The view changes the type of a feature the model reads.
    (repo / 'definitions.py').write_text(
        definitions(repo / 'stats.parquet', trips_type='Float64'))
    act('apply')
    compared = parity.compare(
        trained, parity.signature(parity.registry(project, str(repo), worker.alias),
                                  'driver_model'))
    assert compared['differences'] == ['feature driver_stats:trips is Float64, was Int64']


def test_a_service_with_an_on_demand_view_whose_inputs_it_does_not_list(feast_project, tmp_path):
    import pandas as pd

    from mage_ai.feature_stores import parity

    project, worker = feast_project
    repo, act = file_repo(tmp_path, worker)
    rows = [dict(driver_id=1), dict(driver_id=2)]
    result = parity.skew(project, 'scaled_model', rows, str(repo), worker.alias)
    assert result['same'], result['diff']
    act('skew')
    result = parity.skew(project, 'scaled_model', rows, str(repo), worker.alias)
    assert result['diff']['columns'] == {'driver_stats__trips': 1}

    entities, out = tmp_path / 'rows.parquet', tmp_path / 'training.parquet'
    pd.DataFrame({
        'driver_id': [1], 'event_timestamp': pd.to_datetime(['2026-11-17 12:30'], utc=True),
    }).to_parquet(entities)
    made = parity.training_set(project, 'scaled_model', str(entities), str(out), str(repo),
                               worker.alias)
    assert made['on_demand_left_out'] == ['rating_scaled:scaled']
    assert list(pd.read_parquet(out)['driver_stats__trips']) == [11]


def test_a_value_older_than_the_ttl_is_served_and_is_skew(feast_project, tmp_path):
    """
    Feast serves a value older than its view's TTL, and its training join gives none for
    the same entity: the skew check names the entities a model would score on values it
    never trained on.
    """
    from mage_ai.feature_stores import parity

    project, worker = feast_project
    # The rows are dated 2026-11-17; a TTL of one day makes them old.
    repo, _ = file_repo(tmp_path, worker, ttl_days=1)
    result = parity.skew(project, 'driver_model', [dict(driver_id=1), dict(driver_id=2)],
                         str(repo), worker.alias)
    assert not result['same']
    # Online has both entities; the offline join, as of now, has neither.
    assert result['diff']['rows'] == dict(baseline=0, candidate=2)
    assert result['diff']['samples']['added'] == [dict(driver_id=1), dict(driver_id=2)]

    # The training set keeps a row whose values are older than the TTL, with NULLs; the
    # row inside the TTL has its value.
    import pandas as pd

    entities, out = tmp_path / 'rows.parquet', tmp_path / 'training.parquet'
    pd.DataFrame({
        'driver_id': [1, 1],
        'event_timestamp': pd.to_datetime(['2026-11-17 12:30', '2026-11-25 00:00'], utc=True),
    }).to_parquet(entities)
    made = parity.training_set(project, 'driver_model', str(entities), str(out),
                               str(repo), worker.alias)
    assert made['rows'] == 2
    training = pd.read_parquet(out).sort_values('event_timestamp')
    # Feast's own join of the same rows has one row: it drops the other.
    assert made['rows_left_out_by_feast'] == 1
    assert training['driver_stats__trips'].tolist()[0] == 11
    assert pd.isna(training['driver_stats__trips'].tolist()[1])


def test_the_compose_feast_sql_registry_reads_through_the_sdk(feast_project, feast_url,
                                                              postgres_settings, monkeypatch):
    from mage_ai.feature_stores import parity

    project, worker = feast_project
    # feature_store.yaml reads the database from the environment, as the server does.
    for name, value in dict(
        FEAST_PG_HOST=postgres_settings['host'], FEAST_PG_PORT=str(postgres_settings['port']),
        FEAST_PG_DB='feast', FEAST_PG_USER=postgres_settings['user'],
        FEAST_PG_PASSWORD=postgres_settings['password'],
    ).items():
        monkeypatch.setenv(name, value)
    found = parity.registry(project, str(COMPOSE_REPO), worker.alias)
    assert found['project'] == 'mage_it'
    assert found['feast_version'] == '0.66.0'
    views = {v['name']: v for v in found['feature_views']}
    assert [f['name'] for f in views['driver_hourly_stats']['features']] == [
        'conv_rate', 'acc_rate', 'avg_daily_trips', 'city', 'active']
    signed = parity.signature(found, 'driver_activity')
    assert signed['entities'] == {'driver_id': 'Int64'}
    assert signed['features'][0] == dict(ref='driver_hourly_stats:conv_rate', dtype='Float32')
    assert json.loads(json.dumps(signed)) == signed


CORRECTED = '''
import sys
from datetime import timedelta

import pandas as pd
from feast import Entity, FeatureService, FeatureStore, FeatureView, Field, FileSource
from feast.types import Int64

repo, data = sys.argv[1], sys.argv[2]
# Driver 1's trips at 10:00 were 10, written at 10:05; a correction to 12 was written on
# the 20th. Driver 2 has one row.
pd.DataFrame({
    'driver_id': [1, 1, 2],
    'trips': [10, 12, 20],
    'event_timestamp': pd.to_datetime(['2026-11-17 10:00'] * 3, utc=True),
    'created': pd.to_datetime(['2026-11-17 10:05', '2026-11-20 09:00', '2026-11-17 10:05'],
                              utc=True),
}).to_parquet(data)
driver = Entity(name='driver', join_keys=['driver_id'])
view = FeatureView(
    name='driver_trips', entities=[driver], ttl=timedelta(days=30),
    schema=[Field(name='trips', dtype=Int64)],
    source=FileSource(path=data, timestamp_field='event_timestamp',
                      created_timestamp_column='created'),
)
FeatureStore(repo_path=repo).apply([driver, view, FeatureService(name='trips_model',
                                                                   features=[view])])
'''


def test_a_training_set_leaves_out_rows_written_after_its_time(feast_project, tmp_path):
    import pandas as pd

    from mage_ai.data_preparation import environments
    from mage_ai.feature_stores import parity

    project, worker = feast_project
    repo = tmp_path / 'corrected'
    repo.mkdir()
    (repo / 'feature_store.yaml').write_text(textwrap.dedent(f'''
        project: corrected
        registry: {repo}/registry.db
        provider: local
        online_store:
          type: sqlite
          path: {repo}/online.db
        entity_key_serialization_version: 3
    '''))
    (repo / 'apply.py').write_text(CORRECTED)
    python = str(environments.ensure(worker, log=lambda _: None))
    subprocess.run([python, str(repo / 'apply.py'), str(repo), str(repo / 'trips.parquet')],
                   check=True, capture_output=True, cwd=repo)
    entities = tmp_path / 'entities.parquet'
    pd.DataFrame({
        'driver_id': [1, 1, 2],
        # Before the correction was written, and after it.
        'event_timestamp': pd.to_datetime(['2026-11-18 00:00', '2026-11-21 00:00',
                                           '2026-11-18 00:00'], utc=True),
    }).to_parquet(entities)
    out = tmp_path / 'training.parquet'

    result = parity.training_set(project, 'trips_model', str(entities), str(out), str(repo),
                                 worker.alias)

    rows = pd.read_parquet(out).sort_values(['driver_id', 'event_timestamp'])
    assert list(rows['driver_trips__trips']) == [10, 12, 20]
    # Feast's join gave 12 on the 18th, before the correction existed.
    assert result['rows_leaked'] == 1
    assert result['leaked'] == {'driver_trips__trips': 1}
    assert result['no_written_time'] == []


def test_the_feature_stores_page_reads_saves_compares_and_checks_skew(feast_project, tmp_path):
    """The page's API (FEATURE_STORES_PAGE.md) on a real registry and worker."""
    import asyncio
    from unittest.mock import patch

    from mage_ai.api.resources.FeatureStoreResource import FeatureStoreResource

    project, worker = feast_project
    repo, act = file_repo(tmp_path, worker)
    settings = dict(repo=str(repo), worker=worker.alias)
    with patch('mage_ai.feature_stores.parity._settings', return_value=settings), \
            patch('mage_ai.api.resources.FeatureStoreResource.get_repo_path',
                  return_value=project):
        def page():
            return asyncio.run(FeatureStoreResource.member('default', None))

        service = page().model['services'][0]
        assert (service['name'], service['compared']) == ('driver_model', None)

        resource = page()
        asyncio.run(resource.update(dict(action='save_signature', service='driver_model')))
        saved = resource.model['result']['path']
        assert saved.startswith('feature_signatures/driver_model/')
        assert resource.model['services'][0]['compared']['same']

        resource = page()
        asyncio.run(resource.update(dict(action='skew', service='driver_model',
                                         entity_rows=[dict(driver_id=1), dict(driver_id=2)])))
        assert resource.model['result']['same']

        (repo / 'definitions.py').write_text(
            definitions(repo / 'stats.parquet', trips_type='Float64'))
        act('apply')
        service = page().model['services'][0]
        assert service['compared']['differences'] == [
            'feature driver_stats:trips is Float64, was Int64']
    shutil.rmtree(Path(project, 'feature_signatures'), ignore_errors=True)

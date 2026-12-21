"""
Shared fixtures for integration tests against real services.

Services come from integration_tests/compose.yaml. Tests read their addresses from the
environment and skip when a service is not configured, so a plain run without services
reports skips. The Makefile sets the variables, so a run through it fails when a service
is unreachable.
"""

import functools
import json
import os
import sys
import tempfile
import time
import uuid
from pathlib import Path

# Mage uses a temporary test.db for its own metadata when ENV is test_mage. It has to be
# set before mage_ai is imported.
os.environ['ENV'] = 'test_mage'
# A file of this run's own: unit tests started from the same folder use test.db there, and
# one run's setup emptied the other's database (a block run then restarted its worker for
# good). One folder per run (xdist workers inherit it), one file per worker; child
# processes inherit the file.
if not os.getenv('MAGE_INTEGRATION_DB_DIR'):
    os.environ['MAGE_INTEGRATION_DB_DIR'] = tempfile.mkdtemp(prefix='mage_integration_db_')
os.environ['MAGE_TEST_DB'] = os.path.join(
    os.environ['MAGE_INTEGRATION_DB_DIR'], f"test{os.getenv('PYTEST_XDIST_WORKER', '')}.db",
)

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

import psycopg2  # noqa: E402
import pytest  # noqa: E402

from integration_tests.data import postgres_dataset  # noqa: E402

# The Mage project fixture, shared by the pipeline tests.
pytest_plugins = ['integration_tests.mage_runner']

POSTGRES_ENV = {
    'dbname': 'MAGE_TEST_POSTGRES_DBNAME',
    'host': 'MAGE_TEST_POSTGRES_HOST',
    'password': 'MAGE_TEST_POSTGRES_PASSWORD',
    'port': 'MAGE_TEST_POSTGRES_PORT',
    'user': 'MAGE_TEST_POSTGRES_USER',
}
# Faker rows after the edge rows. 2,500 rows cross the default INSERT page size twice.
FAKER_ROW_COUNT = int(os.getenv('MAGE_TEST_FAKER_ROWS', '2500'))
# A statement waiting on a lock fails after this long, so a leaked transaction shows up as
# an error and not as a hung run.
LOCK_TIMEOUT = '-c lock_timeout=15s'



# A configured service that does not answer: a test waited on it with no end (a NATS source
# benchmark sat 11 minutes on a port nobody listened on), and in CI a service that failed to
# start cost each test its 900 s timeout. A connect, at most 3 s, once per address.
DEFAULT_PORTS = {'http': 80, 'https': 443, 'nats': 4222, 'redis': 6379, 'mongodb': 27017,
                 'postgresql': 5432, 'postgres': 5432, 'sc': 15002, 'tcp': 0}


@functools.lru_cache(maxsize=None)
def _answers(host: str, port: int) -> bool:
    import socket

    try:
        with socket.create_connection((host, port), timeout=3):
            return True
    except OSError:
        return False


def require_service(name: str, host: str, port) -> None:
    """Skips a test whose configured service does not answer, saying so. CI fails on any
    skip (check_no_skips.py), so there it stops the job at once instead of after timeouts."""
    if _answers(host, int(port)):
        return
    pytest.skip(f'{name} is configured but nothing answers on {host}:{port}: start it '
                '(make -C integration_tests up SERVICES=...) or unset its variables')


def require_url(name: str, url: str) -> None:
    from urllib.parse import urlsplit

    # host:port lists (Kafka) and bare host:port values.
    first = url.split(',')[0].strip()
    parts = urlsplit(first if '://' in first else f'tcp://{first}')
    port = parts.port or DEFAULT_PORTS.get(parts.scheme)
    if parts.hostname and port:
        require_service(name, parts.hostname, port)

@pytest.fixture(autouse=True)
def repo_path_of_the_session_project(request):
    """
    A test that uses mage_project runs in it, whatever repository path a fixture of an
    earlier test on the worker left behind: a test that set its own and removed it made
    the next test's pipelines "not exist".
    """
    if 'mage_project' in request.fixturenames:
        from mage_ai.settings.repo import set_repo_path

        set_repo_path(request.getfixturevalue('mage_project'))


@pytest.fixture(scope='session')
def postgres_settings():
    settings = {key: os.getenv(variable) for key, variable in POSTGRES_ENV.items()}
    missing = [POSTGRES_ENV[key] for key, value in settings.items() if not value]
    if missing:
        pytest.skip(f'PostgreSQL is not configured: {", ".join(missing)} unset')
    require_service('PostgreSQL', settings['host'], settings['port'])
    return settings


@pytest.fixture
def pg(postgres_settings):
    """
    A psycopg2 connection that bypasses Mage, for setup and for reading results.
    """
    connection = psycopg2.connect(options=LOCK_TIMEOUT, **postgres_settings)
    yield connection
    connection.close()


@pytest.fixture
def schema(pg):
    """
    A schema used by one test and dropped after it.
    """
    name = f'it_{uuid.uuid4().hex[:12]}'
    with pg.cursor() as cursor:
        cursor.execute(f'CREATE SCHEMA {name}')
    pg.commit()
    yield name
    pg.rollback()
    with pg.cursor() as cursor:
        cursor.execute(f'DROP SCHEMA {name} CASCADE')
    pg.commit()


@pytest.fixture
def mage_postgres(postgres_settings, schema):
    """
    Mage's client. It depends on schema, so it closes before the schema is dropped.
    """
    from mage_ai.io.postgres import Postgres

    client = Postgres(verbose=False, options=LOCK_TIMEOUT, **postgres_settings)
    client.open()
    yield client
    client.close()


@pytest.fixture
def profile_schema(schema, monkeypatch):
    """
    The test's schema, which the test_schema profile of the project's io_config.yaml
    uses. SQL blocks interpolate their profile, not their schema.
    """
    monkeypatch.setenv('MAGE_TEST_SCHEMA', schema)
    return schema


@pytest.fixture(scope='session')
def source_rows():
    return postgres_dataset.edge_rows() + postgres_dataset.faker_rows(FAKER_ROW_COUNT)


@pytest.fixture
def source_table(pg, schema, source_rows):
    postgres_dataset.create_source_table(pg, schema, 'src', source_rows)
    return 'src'


@pytest.fixture(scope='session')
def redis_url():
    url = os.getenv('MAGE_TEST_REDIS_URL')
    if not url:
        pytest.skip('Redis is not configured: MAGE_TEST_REDIS_URL unset')
    require_url('Redis', url)
    return url


@pytest.fixture(scope='session')
def api_url():
    url = os.getenv('MAGE_TEST_API_URL')
    if not url:
        pytest.skip('The test API is not configured: MAGE_TEST_API_URL unset')
    require_url('The test API', url)
    return url.rstrip('/')


@pytest.fixture
def collection():
    """A collection name on the test API, unique to the test."""
    return f'c_{uuid.uuid4().hex[:12]}'


@pytest.fixture(scope='session')
def feast_url():
    url = os.getenv('MAGE_TEST_FEAST_URL')
    if not url:
        pytest.skip('Feast is not configured: MAGE_TEST_FEAST_URL unset')
    require_url('Feast', url)
    return url.rstrip('/')


@pytest.fixture
def feast_offline(postgres_settings, feast_url):
    """
    Mage's PostgreSQL client on the database of Feast's offline store. Rows a test
    writes for its drivers are deleted afterwards.
    """
    from mage_ai.io.postgres import Postgres

    client = Postgres(
        verbose=False, options=LOCK_TIMEOUT, **dict(postgres_settings, dbname='feast'),
    )
    client.open()
    client.written_drivers = []
    yield client
    if client.written_drivers:
        client.execute(
            'DELETE FROM driver_hourly_stats WHERE driver_id = ANY(%(ids)s)',
            ids=list(client.written_drivers),
        )
    client.close()


@pytest.fixture(scope='session')
def mlflow_url():
    url = os.getenv('MAGE_TEST_MLFLOW_URL')
    if not url:
        pytest.skip('MLflow is not configured: MAGE_TEST_MLFLOW_URL unset')
    require_url('MLflow', url)
    os.environ.setdefault('MLFLOW_DISABLE_AGENT_HINT', '1')
    return url.rstrip('/')


@pytest.fixture
def duckdb_path(tmp_path):
    return str(tmp_path / 'test.duckdb')


@pytest.fixture
def duckdb_client(duckdb_path):
    """Mage's DuckDB client on a new database file holding the source table src."""
    from integration_tests.data import duckdb_dataset
    from mage_ai.io.duckdb import DuckDB

    client = DuckDB(database=duckdb_path, verbose=False)
    duckdb_dataset.create_source_table(client.conn)
    yield client
    client.close()


S3_ENV = {
    'endpoint_url': 'MAGE_TEST_S3_ENDPOINT',
    'aws_access_key_id': 'MAGE_TEST_S3_ACCESS_KEY',
    'aws_secret_access_key': 'MAGE_TEST_S3_SECRET_KEY',
}


@pytest.fixture(scope='session')
def s3_settings():
    settings = {key: os.getenv(variable) for key, variable in S3_ENV.items()}
    missing = [S3_ENV[key] for key, value in settings.items() if not value]
    if missing:
        pytest.skip(f'S3 is not configured: {", ".join(missing)} unset')
    require_url('S3', settings['endpoint_url'])
    return dict(settings, region_name='us-east-1')


@pytest.fixture(scope='session')
def s3(s3_settings):
    """A boto3 client that bypasses Mage, for setup and for reading results."""
    import boto3

    return boto3.client('s3', **s3_settings)


@pytest.fixture
def bucket(s3):
    """A bucket used by one test, emptied and removed after it."""
    name = f'it-{uuid.uuid4().hex[:12]}'
    s3.create_bucket(Bucket=name)
    yield name
    for page in s3.get_paginator('list_objects_v2').paginate(Bucket=name):
        keys = [{'Key': item['Key']} for item in page.get('Contents', [])]
        if keys:
            s3.delete_objects(Bucket=name, Delete={'Objects': keys})
    s3.delete_bucket(Bucket=name)


@pytest.fixture(scope='session')
def gcs_url():
    """The Google Cloud Storage emulator (fake-gcs-server)."""
    url = os.getenv('MAGE_TEST_GCS_URL')
    if not url:
        pytest.skip('Google Cloud Storage is not configured: MAGE_TEST_GCS_URL unset')
    require_url('Google Cloud Storage', url)
    return url


@pytest.fixture(autouse=True)
def _fresh_boto3_session():
    """boto3's default session keeps the credentials it first resolved for the whole
    process: a test that set AWS_ACCESS_KEY_ID to another account's keys left them to the
    next tests of its worker, whose S3 calls failed with InvalidAccessKeyId (I-762)."""
    boto3 = sys.modules.get('boto3')
    if boto3 is not None:
        boto3.DEFAULT_SESSION = None
    yield
    boto3 = sys.modules.get('boto3')
    if boto3 is not None:
        boto3.DEFAULT_SESSION = None


@pytest.fixture
def gcs(gcs_url, monkeypatch):
    """A bucket of the emulator used by one test, with STORAGE_EMULATOR_HOST set for the
    programs the test runs; emptied and removed after it. Through the emulator's JSON API:
    no Google library (the GCS programs that brought one run on the engine now)."""
    monkeypatch.setenv('STORAGE_EMULATOR_HOST', gcs_url)
    # No '-': object_store writes it %2D in the URL, which the emulator does not decode.
    bucket = _GcsBucket(gcs_url, f'it{uuid.uuid4().hex[:12]}')
    yield bucket
    bucket.remove()


class _GcsBucket:
    """A bucket of fake-gcs-server: `name`, and `blob(name).upload_from_string(data)` as
    google-cloud-storage's."""

    def __init__(self, url, name):
        self.url, self.name = url.rstrip('/'), name
        self._call('POST', '/storage/v1/b?project=test', json.dumps({'name': name}).encode())

    def _call(self, method, path, body=None, content_type='application/json'):
        import urllib.request

        request = urllib.request.Request(f'{self.url}{path}', data=body, method=method,
                                         headers={'Content-Type': content_type})
        with urllib.request.urlopen(request, timeout=30) as response:
            text = response.read()
        return json.loads(text) if text else None

    def blob(self, name):
        bucket = self

        class Blob:
            def upload_from_string(self, data):
                from urllib.parse import quote

                data = data.encode() if isinstance(data, str) else data
                bucket._call('POST', f'/upload/storage/v1/b/{bucket.name}/o?uploadType=media'
                                     f'&name={quote(name, safe="")}', data,
                             'application/octet-stream')

        return Blob()

    def remove(self):
        from urllib.parse import quote

        listed = self._call('GET', f'/storage/v1/b/{self.name}/o') or {}
        for item in listed.get('items', []):
            self._call('DELETE', f'/storage/v1/b/{self.name}/o/{quote(item["name"], safe="")}')
        self._call('DELETE', f'/storage/v1/b/{self.name}')


@pytest.fixture
def azure_container():
    """A container of Azurite (CI only) used by one test, removed after it."""
    connection = os.getenv('MAGE_TEST_AZURE_CONNECTION')
    if not connection:
        pytest.skip('Azure Blob Storage is not configured: MAGE_TEST_AZURE_CONNECTION unset')
    from azure.storage.blob import BlobServiceClient

    client = BlobServiceClient.from_connection_string(connection)
    container = client.create_container(f'it{uuid.uuid4().hex[:12]}')
    yield connection, container
    container.delete_container()


@pytest.fixture
def mage_s3(s3_settings):
    """Mage's S3 client."""
    from mage_ai.io.s3 import S3

    return S3(verbose=False, **s3_settings)


@pytest.fixture
def s3_env(s3_settings, monkeypatch):
    """
    The AWS environment variables, which Mage's S3 block output storage reads through
    boto3.
    """
    monkeypatch.setenv('AWS_ENDPOINT_URL', s3_settings['endpoint_url'])
    monkeypatch.setenv('AWS_ACCESS_KEY_ID', s3_settings['aws_access_key_id'])
    monkeypatch.setenv('AWS_SECRET_ACCESS_KEY', s3_settings['aws_secret_access_key'])
    monkeypatch.setenv('AWS_DEFAULT_REGION', s3_settings['region_name'])
    return s3_settings


@pytest.fixture
def connector_config(s3_settings, bucket):
    """The S3 settings of the mage_integrations connectors, for the test bucket."""
    return dict(
        bucket=bucket,
        aws_access_key_id=s3_settings['aws_access_key_id'],
        aws_secret_access_key=s3_settings['aws_secret_access_key'],
        aws_endpoint=s3_settings['endpoint_url'],
        aws_region=s3_settings['region_name'],
    )


@pytest.fixture(scope='session')
def ssh_bastion():
    """The compose SSH bastion: host, port, user, password, and its container (to add keys)."""
    host, port = os.getenv('MAGE_TEST_SSH_HOST'), os.getenv('MAGE_TEST_SSH_PORT')
    if not host or not port:
        pytest.skip('The SSH bastion is not configured: MAGE_TEST_SSH_HOST or '
                    'MAGE_TEST_SSH_PORT unset')
    require_service('The SSH bastion', host, port)
    import subprocess

    container = subprocess.run(
        ['docker', 'ps', '-q', '--filter', 'label=com.docker.compose.service=ssh-bastion'],
        capture_output=True, text=True,
    ).stdout.split()
    return dict(host=host, port=int(port), user='mage', password='bastion-pass',
                container=container[0] if container else None)


MYSQL_ENV = {
    'host': 'MAGE_TEST_MYSQL_HOST',
    'port': 'MAGE_TEST_MYSQL_PORT',
    'user': 'MAGE_TEST_MYSQL_USER',
    'password': 'MAGE_TEST_MYSQL_PASSWORD',
}


MARIADB_ENV = {
    'host': 'MAGE_TEST_MARIADB_HOST',
    'port': 'MAGE_TEST_MARIADB_PORT',
    'user': 'MAGE_TEST_MARIADB_USER',
    'password': 'MAGE_TEST_MARIADB_PASSWORD',
}


@pytest.fixture(scope='session')
def mariadb_settings():
    settings = {key: os.getenv(variable) for key, variable in MARIADB_ENV.items()}
    missing = [MARIADB_ENV[key] for key, value in settings.items() if not value]
    if missing:
        pytest.skip(f'MariaDB is not configured: {", ".join(missing)} unset')
    require_service('MariaDB', settings['host'], settings['port'])
    return dict(settings, port=int(settings['port']))


@pytest.fixture
def mariadb_database(mariadb_settings):
    """A MariaDB database used by one test and dropped after it."""
    import mysql.connector

    name = f'it_{uuid.uuid4().hex[:12]}'
    connection = mysql.connector.connect(**mariadb_settings)
    with connection.cursor() as cursor:
        cursor.execute(f'CREATE DATABASE `{name}`')
    yield name
    with connection.cursor() as cursor:
        cursor.execute(f'DROP DATABASE `{name}`')
    connection.close()


@pytest.fixture(scope='session')
def mysql_settings():
    settings = {key: os.getenv(variable) for key, variable in MYSQL_ENV.items()}
    missing = [MYSQL_ENV[key] for key, value in settings.items() if not value]
    if missing:
        pytest.skip(f'MySQL is not configured: {", ".join(missing)} unset')
    require_service('MySQL', settings['host'], settings['port'])
    return dict(settings, port=int(settings['port']))


@pytest.fixture
def mysql_database(mysql_settings):
    """A database used by one test and dropped after it."""
    import mysql.connector

    name = f'it_{uuid.uuid4().hex[:12]}'
    connection = mysql.connector.connect(**mysql_settings)
    with connection.cursor() as cursor:
        cursor.execute(f'CREATE DATABASE `{name}`')
    yield name
    with connection.cursor() as cursor:
        cursor.execute(f'DROP DATABASE `{name}`')
    connection.close()


@pytest.fixture
def my(mysql_settings, mysql_database):
    """A mysql-connector connection that bypasses Mage, for setup and for reading results."""
    import mysql.connector

    connection = mysql.connector.connect(database=mysql_database, **mysql_settings)
    # Each read sees committed data; a transaction left open kept its snapshot.
    connection.autocommit = True
    yield connection
    connection.close()


@pytest.fixture
def mage_mysql(mysql_settings, mysql_database):
    """Mage's MySQL client on the test's database."""
    from mage_ai.io.mysql import MySQL

    client = MySQL(database=mysql_database, verbose=False, **mysql_settings)
    client.open()
    yield client
    client.close()


@pytest.fixture
def mysql_source(my):
    """The source table src, with one column per MySQL type."""
    from integration_tests.data import mysql_dataset

    with my.cursor() as cursor:
        mysql_dataset.create_source_table(cursor)
    my.commit()
    return 'src'


@pytest.fixture(scope='session')
def sqs_url():
    url = os.getenv('MAGE_TEST_SQS_URL')
    if not url:
        pytest.skip('SQS is not configured: MAGE_TEST_SQS_URL unset')
    require_url('SQS', url)
    return url


@pytest.fixture
def sqs_queue(sqs_url):
    """A queue of the SQS server, its client and its name, deleted after the test."""
    import boto3

    client = boto3.client('sqs', endpoint_url=sqs_url, region_name='us-east-1',
                          aws_access_key_id='test', aws_secret_access_key='test')
    name = f'it_{uuid.uuid4().hex[:12]}'
    url = client.create_queue(QueueName=name, Attributes={'VisibilityTimeout': '5'})['QueueUrl']
    yield client, name, url
    client.delete_queue(QueueUrl=url)


@pytest.fixture(scope='session')
def kinesis_url():
    url = os.getenv('MAGE_TEST_KINESIS_URL')
    if not url:
        pytest.skip('Kinesis is not configured: MAGE_TEST_KINESIS_URL unset')
    require_url('Kinesis', url)
    return url


@pytest.fixture
def kinesis_stream(kinesis_url):
    """A stream of the Kinesis emulator with 2 shards, its client and its name, deleted after
    the test."""
    import time

    import boto3

    client = boto3.client('kinesis', endpoint_url=kinesis_url, region_name='us-east-1',
                          aws_access_key_id='test', aws_secret_access_key='test')
    name = f'it_{uuid.uuid4().hex[:12]}'
    client.create_stream(StreamName=name, ShardCount=2)
    deadline = time.monotonic() + 60
    while client.describe_stream_summary(StreamName=name)[
            'StreamDescriptionSummary']['StreamStatus'] != 'ACTIVE':
        assert time.monotonic() < deadline, 'the Kinesis stream did not become active'
        time.sleep(0.2)
    yield client, name
    client.delete_stream(StreamName=name, EnforceConsumerDeletion=True)


@pytest.fixture(scope='session')
def pubsub_host():
    host = os.getenv('MAGE_TEST_PUBSUB_HOST')
    if not host:
        pytest.skip('Pub/Sub is not configured: MAGE_TEST_PUBSUB_HOST unset')
    require_url('Pub/Sub', host)
    return host


@pytest.fixture(scope='session')
def opensearch_url():
    url = os.getenv('MAGE_TEST_OPENSEARCH_URL')
    if not url:
        pytest.skip('OpenSearch is not configured: MAGE_TEST_OPENSEARCH_URL unset')
    require_url('OpenSearch', url)
    return url


@pytest.fixture(scope='session')
def elasticsearch_url():
    url = os.getenv('MAGE_TEST_ELASTICSEARCH_URL')
    if not url:
        pytest.skip('Elasticsearch is not configured: MAGE_TEST_ELASTICSEARCH_URL unset')
    require_url('Elasticsearch', url)
    return url


@pytest.fixture(scope='session')
def influxdb():
    """The test InfluxDB: its URL, org, bucket and operator token (compose.yaml)."""
    url = os.getenv('MAGE_TEST_INFLUXDB_URL')
    if not url:
        pytest.skip('InfluxDB is not configured: MAGE_TEST_INFLUXDB_URL unset')
    require_url('InfluxDB', url)
    return dict(url=url, org='mage', bucket='data', token='mage-test-token')


@pytest.fixture(scope='session')
def dynamodb_url():
    url = os.getenv('MAGE_TEST_DYNAMODB_URL')
    if not url:
        pytest.skip('DynamoDB is not configured: MAGE_TEST_DYNAMODB_URL unset')
    require_url('DynamoDB', url)
    return url


@pytest.fixture
def dynamodb(dynamodb_url):
    """A boto3 DynamoDB client of DynamoDB Local, and the tables one test made, deleted
    after it."""
    import boto3

    client = boto3.client('dynamodb', endpoint_url=dynamodb_url, region_name='us-west-2',
                          aws_access_key_id='mage', aws_secret_access_key='mage-secret')
    made = []

    def table(name, keys, definitions):
        name = f'{name}_{uuid.uuid4().hex[:8]}'
        client.create_table(
            TableName=name, BillingMode='PAY_PER_REQUEST',
            KeySchema=[{'AttributeName': k, 'KeyType': kind} for k, kind in keys],
            AttributeDefinitions=[{'AttributeName': a, 'AttributeType': t}
                                  for a, t in definitions])
        made.append(name)
        return name

    client.make_table = table
    yield client
    for name in made:
        client.delete_table(TableName=name)


@pytest.fixture(scope='session')
def mongodb_url():
    url = os.getenv('MAGE_TEST_MONGODB_URL')
    if not url:
        pytest.skip('MongoDB is not configured: MAGE_TEST_MONGODB_URL unset')
    require_url('MongoDB', url)
    return url


@pytest.fixture
def mongo(mongodb_url):
    """A pymongo database used by one test and dropped after it."""
    from pymongo import MongoClient

    client = MongoClient(mongodb_url, uuidRepresentation='standard')
    name = f'it_{uuid.uuid4().hex[:12]}'
    yield client[name]
    client.drop_database(name)
    client.close()


@pytest.fixture
def mage_mongodb(mongodb_url, mongo):
    """Mage's MongoDB client on the test's database."""
    from mage_ai.io.mongodb import MongoDB

    client = MongoDB(connection_string=mongodb_url, database=mongo.name, verbose=False)
    yield client
    client.client.close()


CLICKHOUSE_ENV = {
    'host': 'MAGE_TEST_CLICKHOUSE_HOST',
    'port': 'MAGE_TEST_CLICKHOUSE_PORT',
    'username': 'MAGE_TEST_CLICKHOUSE_USER',
    'password': 'MAGE_TEST_CLICKHOUSE_PASSWORD',
}


@pytest.fixture(scope='session')
def clickhouse_settings():
    settings = {key: os.getenv(variable) for key, variable in CLICKHOUSE_ENV.items()}
    missing = [CLICKHOUSE_ENV[key] for key, value in settings.items() if not value]
    if missing:
        pytest.skip(f'ClickHouse is not configured: {", ".join(missing)} unset')
    require_service('ClickHouse', settings['host'], settings['port'])
    return dict(settings, port=int(settings['port']))


@pytest.fixture
def clickhouse_database(clickhouse_settings, monkeypatch):
    """A database used by one test and dropped after it."""
    import clickhouse_connect

    name = f'it_{uuid.uuid4().hex[:12]}'
    admin = clickhouse_connect.get_client(**clickhouse_settings)
    admin.command(f'CREATE DATABASE {name}')
    # The clickhouse profile of the project's io_config.yaml uses this database.
    monkeypatch.setenv('MAGE_TEST_CLICKHOUSE_DATABASE', name)
    yield name
    admin.command(f'DROP DATABASE IF EXISTS {name}')
    admin.close()


@pytest.fixture
def ch(clickhouse_settings, clickhouse_database):
    """A clickhouse-connect client that bypasses Mage."""
    import clickhouse_connect

    client = clickhouse_connect.get_client(database=clickhouse_database, **clickhouse_settings)
    yield client
    client.close()


@pytest.fixture
def mage_clickhouse(clickhouse_settings, clickhouse_database):
    from mage_ai.io.clickhouse import ClickHouse

    return ClickHouse(database=clickhouse_database, verbose=False, **clickhouse_settings)


@pytest.fixture(scope='session')
def kafka_bootstrap():
    server = os.getenv('MAGE_TEST_KAFKA_BOOTSTRAP')
    if not server:
        pytest.skip('Kafka is not configured: MAGE_TEST_KAFKA_BOOTSTRAP unset')
    require_url('Kafka', server)
    return server


@pytest.fixture(scope='session')
def spark_remote():
    """A Spark Connect server (services/spark) that reaches Kafka as kafka:9092."""
    remote = os.getenv('MAGE_TEST_SPARK_REMOTE')
    if not remote:
        pytest.skip('Spark Connect is not configured: MAGE_TEST_SPARK_REMOTE unset')
    require_url('Spark Connect', remote)
    return remote


@pytest.fixture
def kafka_topic(kafka_bootstrap):
    """A topic with 2 partitions, used by one test and deleted after it."""
    from kafka.admin import KafkaAdminClient, NewTopic

    name = f'it_{uuid.uuid4().hex[:12]}'
    admin = KafkaAdminClient(bootstrap_servers=kafka_bootstrap)
    admin.create_topics([NewTopic(name, num_partitions=2, replication_factor=1)])
    yield name
    admin.delete_topics([name])
    admin.close()


TRINO_CATALOGS = ['memory', 'iceberg', 'delta']


@pytest.fixture(scope='session')
def trino_settings():
    host, port = os.getenv('MAGE_TEST_TRINO_HOST'), os.getenv('MAGE_TEST_TRINO_PORT')
    if not (host and port):
        pytest.skip('Trino is not configured: MAGE_TEST_TRINO_HOST or MAGE_TEST_TRINO_PORT unset')
    require_service('Trino', host, port)
    return dict(host=host, port=int(port), user='mage')


@pytest.fixture(params=TRINO_CATALOGS)
def trino_catalog(request):
    """Each Trino catalog: memory, iceberg (Iceberg in MinIO) and delta (Delta Lake)."""
    return request.param


@pytest.fixture
def trino_schema(trino_settings, trino_catalog, monkeypatch):
    """A schema of trino_catalog used by one test, dropped with its tables after it."""
    import trino

    name = f'it_{uuid.uuid4().hex[:12]}'
    connection = trino.dbapi.connect(**trino_settings)
    cursor = connection.cursor()
    cursor.execute(f'CREATE SCHEMA {trino_catalog}.{name}')
    cursor.fetchall()
    # The trino profile of the project's io_config.yaml uses this catalog and schema.
    monkeypatch.setenv('MAGE_TEST_TRINO_CATALOG', trino_catalog)
    monkeypatch.setenv('MAGE_TEST_TRINO_SCHEMA', name)
    yield name
    cursor.execute(f'DROP SCHEMA IF EXISTS {trino_catalog}.{name} CASCADE')
    cursor.fetchall()
    connection.close()


@pytest.fixture
def tr(trino_settings, trino_catalog, trino_schema):
    """A function that runs a statement with the trino client, bypassing Mage."""
    import trino

    connection = trino.dbapi.connect(
        catalog=trino_catalog, schema=trino_schema, **trino_settings,
    )

    def run(statement):
        cursor = connection.cursor()
        cursor.execute(statement)
        return cursor.fetchall()

    yield run
    connection.close()


@pytest.fixture
def mage_trino(trino_settings, trino_catalog, trino_schema):
    from mage_ai.io.trino import Trino

    client = Trino(
        catalog=trino_catalog, schema=trino_schema, verbose=False, **trino_settings,
    )
    client.open()
    yield client
    client.close()


@pytest.fixture(scope='session')
def rabbitmq_settings():
    port = os.getenv('MAGE_TEST_RABBITMQ_PORT')
    if not port:
        pytest.skip('RabbitMQ is not configured: MAGE_TEST_RABBITMQ_PORT unset')
    require_service('RabbitMQ', '127.0.0.1', port)
    return dict(
        connection_host='127.0.0.1',
        connection_port=int(port),
        username=os.environ['MAGE_TEST_RABBITMQ_USER'],
        password=os.environ['MAGE_TEST_RABBITMQ_PASSWORD'],
    )


@pytest.fixture
def rabbitmq_channel(rabbitmq_settings):
    """A pika channel that bypasses Mage."""
    import pika

    connection = pika.BlockingConnection(pika.ConnectionParameters(
        host=rabbitmq_settings['connection_host'],
        port=rabbitmq_settings['connection_port'],
        credentials=pika.PlainCredentials(
            rabbitmq_settings['username'], rabbitmq_settings['password'],
        ),
    ))
    channel = connection.channel()
    yield channel
    if connection.is_open:
        connection.close()


@pytest.fixture
def rabbitmq_queue(rabbitmq_channel):
    """A durable queue used by one test and deleted after it."""
    name = f'it_{uuid.uuid4().hex[:12]}'
    rabbitmq_channel.queue_declare(name, durable=True)
    yield name
    if rabbitmq_channel.is_open:
        rabbitmq_channel.queue_delete(name)


@pytest.fixture(scope='session')
def db2_settings():
    port = os.getenv('MAGE_TEST_DB2_PORT')
    if not port:
        pytest.skip('Db2 is not configured: MAGE_TEST_DB2_PORT unset')
    require_service('Db2', '127.0.0.1', port)
    pytest.importorskip('ibm_db')
    return dict(database='testdb', host='127.0.0.1', port=int(port), user='db2inst1',
                password=os.environ['MAGE_TEST_DB2_PASSWORD'])


# Babelfish in compose unless set: the test project's io_config.yaml reads them too.
os.environ.setdefault('MAGE_TEST_MSSQL_USER', 'babelfish_user')
os.environ.setdefault('MAGE_TEST_MSSQL_DATABASE', 'master')
os.environ.setdefault('MAGE_TEST_MSSQL_HOST', '127.0.0.1')


@pytest.fixture(scope='session')
def mssql_settings():
    port = os.getenv('MAGE_TEST_MSSQL_PORT')
    if not port:
        pytest.skip('SQL Server is not configured: MAGE_TEST_MSSQL_PORT unset')
    require_service('SQL Server', os.getenv('MAGE_TEST_MSSQL_HOST', '127.0.0.1'), port)
    pytest.importorskip('pymssql')
    # Babelfish in compose by default; MAGE_TEST_MSSQL_USER=sa and a port of SQL Server or
    # Azure SQL Edge run the same tests on Microsoft's engine (on a developer's machine).
    return dict(database=os.getenv('MAGE_TEST_MSSQL_DATABASE', 'master'),
                host=os.getenv('MAGE_TEST_MSSQL_HOST', '127.0.0.1'), port=int(port),
                user=os.getenv('MAGE_TEST_MSSQL_USER', 'babelfish_user'),
                password=os.environ['MAGE_TEST_MSSQL_PASSWORD'], driver='pymssql')


@pytest.fixture
def mssql_schema(mssql_settings, monkeypatch):
    """A schema of one test, dropped with its tables after it."""
    import pymssql

    name = f'it_{uuid.uuid4().hex[:10]}'
    connection = pymssql.connect(
        server=mssql_settings['host'], port=str(mssql_settings['port']),
        user=mssql_settings['user'], password=mssql_settings['password'],
        database=mssql_settings['database'], autocommit=True,
    )
    monkeypatch.setenv('MAGE_TEST_MSSQL_SCHEMA', name)
    with connection.cursor() as cursor:
        cursor.execute(f'CREATE SCHEMA {name}')
    yield name, connection

    with connection.cursor() as cursor:
        cursor.execute(
            'SELECT table_name FROM information_schema.tables WHERE table_schema = %s', (name,),
        )
        for (table,) in cursor.fetchall():
            cursor.execute(f'DROP TABLE {name}.{table}')
        cursor.execute(f'DROP SCHEMA {name}')
    connection.close()


@pytest.fixture
def db2_schema(db2_settings, monkeypatch):
    """A schema of one test, dropped with its tables after it."""
    import ibm_db_dbi

    name = f'IT_{uuid.uuid4().hex[:10].upper()}'
    dsn = (f"DATABASE={db2_settings['database']};HOSTNAME={db2_settings['host']};"
           f"PORT={db2_settings['port']};PROTOCOL=TCPIP;")
    connection = ibm_db_dbi.connect(dsn, db2_settings['user'], db2_settings['password'])
    monkeypatch.setenv('MAGE_TEST_DB2_SCHEMA', name)
    yield name, connection

    def drop():
        with connection.cursor() as cursor:
            cursor.execute(
                "SELECT TABNAME FROM SYSCAT.TABLES WHERE TABSCHEMA = ? AND TYPE = 'T'", (name,),
            )
            for (table,) in cursor.fetchall():
                cursor.execute(f'DROP TABLE "{name}"."{table}"')
            cursor.execute(
                'SELECT 1 FROM SYSCAT.SCHEMATA WHERE SCHEMANAME = ?', (name,),
            )
            if cursor.fetchone():
                cursor.execute(f'DROP SCHEMA "{name}" RESTRICT')
        connection.commit()

    # Tests in parallel change the catalog too: a drop can be chosen as a deadlock's victim
    # (SQL0911N), which rolls it back; it is tried again.
    for attempt in range(5):
        try:
            drop()
            break
        except ibm_db_dbi.Error as error:
            connection.rollback()
            if 'SQL0911N' not in str(error) or attempt == 4:
                raise
            time.sleep(1 + attempt)
    connection.close()


@pytest.fixture(scope='session')
def ibm_mq():
    """The IBM MQ queue manager, and the MQ client library the engine loads."""
    port = os.getenv('MAGE_TEST_IBM_MQ_PORT')
    if not port:
        pytest.skip('IBM MQ is not configured: MAGE_TEST_IBM_MQ_PORT unset')
    require_service('IBM MQ', '127.0.0.1', port)
    library = os.getenv('MAGE_TEST_MQ_LIBRARY')
    if not library or not os.path.exists(library):
        pytest.skip('The IBM MQ client library is not configured: MAGE_TEST_MQ_LIBRARY unset')
    from integration_tests.ibm_mq.admin import IbmMqAdmin

    return IbmMqAdmin(
        port=int(port),
        web_port=int(os.environ['MAGE_TEST_IBM_MQ_WEB_PORT']),
        user=os.environ['MAGE_TEST_IBM_MQ_USER'],
        password=os.environ['MAGE_TEST_IBM_MQ_PASSWORD'],
        admin_password=os.environ['MAGE_TEST_IBM_MQ_ADMIN_PASSWORD'],
        library=library,
    ).wait_ready()


@pytest.fixture(scope='session')
def toxiproxy_url():
    url = os.getenv('MAGE_TEST_TOXIPROXY_URL')
    if not url:
        pytest.skip('Toxiproxy is not configured: MAGE_TEST_TOXIPROXY_URL unset')
    require_url('Toxiproxy', url)
    return url


@pytest.fixture(scope='session')
def nats_url():
    url = os.getenv('MAGE_TEST_NATS_URL')
    if not url:
        pytest.skip('NATS is not configured: MAGE_TEST_NATS_URL unset')
    require_url('NATS', url)
    return url


@pytest.fixture(scope='session')
def activemq_port():
    port = os.getenv('MAGE_TEST_ACTIVEMQ_PORT')
    if not port:
        pytest.skip('ActiveMQ is not configured: MAGE_TEST_ACTIVEMQ_PORT unset')
    require_service('ActiveMQ', '127.0.0.1', port)
    return int(port)


# Tests that compile Rust blocks share one cargo target directory, which cargo locks for
# a build: in parallel they waited on each other past their time limits. With
# --dist loadgroup they run one after another on one worker, on a warm build.
RUST_BUILD_TESTS = (
    'integration_tests/benchmark/test_rust_pipeline_benchmark.py',
    'integration_tests/chains/test_compiled_chains.py',
    'integration_tests/postgres/test_rust_pipelines.py',
    'integration_tests/topologies/',
    'integration_tests/tutorials/',
)
# Tests that build a service image, compiling the engine in Docker: at once they shared the
# runner's cores and both passed 900 s (I-811). One after another, the second reuses the
# first's layers; the first has the limit of a cold Rust build.
IMAGE_BUILD_TESTS = (
    'integration_tests/deploy/test_docker_deploy.py',
    'integration_tests/deploy/test_kubernetes_deploy.py',
)


# Before xdist's own hook, which reads the xdist_group markers to schedule the tests.
@pytest.hookimpl(tryfirst=True)
def pytest_collection_modifyitems(config, items):
    from integration_tests.exported_services import RUST_BUILD_TIMEOUT

    for item in items:
        # Tests that cut the network share Toxiproxy's ports: one at a time.
        if 'toxiproxy_url' in getattr(item, 'fixturenames', ()):
            item.add_marker(pytest.mark.xdist_group('toxiproxy'))
        if item.nodeid.startswith(RUST_BUILD_TESTS):
            item.add_marker(pytest.mark.xdist_group('rust_builds'))
        elif item.nodeid.startswith(IMAGE_BUILD_TESTS):
            item.add_marker(pytest.mark.xdist_group('image_builds'))
            item.add_marker(pytest.mark.timeout(RUST_BUILD_TIMEOUT))


# How much of each service log a failed test's report shows.
SERVICE_LOG_TAIL = 6000


@pytest.hookimpl(hookwrapper=True)
def pytest_runtest_makereport(item, call):
    """
    A failed test's report ends with the tail of every service log under its temporary
    folder (RunningService writes service-<port>.log there): CI keeps no other copy, and a
    stream that stalled or a service that never joined its group can only be explained from
    them.
    """
    outcome = yield
    report = outcome.get_result()
    if report.when != 'call' or not report.failed:
        return
    tmp_path = item.funcargs.get('tmp_path') if hasattr(item, 'funcargs') else None
    if tmp_path is None:
        return
    logs = sorted(Path(tmp_path).rglob('service-*.log'))
    for path in logs:
        try:
            text = path.read_text(errors='replace')
        except OSError:
            continue
        report.sections.append(
            (f'service log {path.relative_to(tmp_path)}', text[-SERVICE_LOG_TAIL:]))

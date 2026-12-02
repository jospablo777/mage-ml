"""
Spark streams into Iceberg and Delta tables (services/spark has both formats' jars): the
pipeline test_exported_stream runs on Spark into a table created from its first messages,
and a batch written again (as after a failure, before Spark records it done) adds no rows.
Iceberg tables go through the REST catalog into MinIO; Delta tables are folders on the
Spark server.
"""
import json
import textwrap
import time
import uuid
from pathlib import Path

import pytest

from integration_tests.iceberg.test_iceberg_stream import (  # noqa: F401
    catalog,
    iceberg_uri,
)
from integration_tests.kafka.test_exported_stream import (  # noqa: F401 - fixtures
    produce,
    stream_pipeline,
    topics,
)
from integration_tests.spark.test_spark_stream import SPARK_ENVIRON, expected

ICEBERG_SINK = '''
connector_type: iceberg
catalog:
  type: rest
  uri: "{{ env_var('ICEBERG_URI') }}"
  s3.endpoint: "{{ env_var('ICEBERG_S3_ENDPOINT') }}"
  s3.access-key-id: "{{ env_var('ICEBERG_S3_KEY') }}"
  s3.secret-access-key: "{{ env_var('ICEBERG_S3_SECRET') }}"
  s3.path-style-access: "true"
  client.region: us-east-1
table: %(table)s
create_table: true
columns:
  amount: decimal(12, 2)
partition_by: [bucket(4, id)]
'''
DELTA_SINK = '''
connector_type: delta
table: %(table)s
create_table: true
columns:
  amount: decimal(12, 2)
'''


@pytest.fixture
def spark_iceberg_env(iceberg_uri, s3_settings):  # noqa: F811
    """What Spark reaches the catalog and MinIO with, on the compose network."""
    return dict(
        SPARK_ENVIRON,
        ICEBERG_URI='http://iceberg-rest:8181',
        ICEBERG_S3_ENDPOINT='http://minio:9000',
        ICEBERG_S3_KEY=s3_settings['aws_access_key_id'],
        ICEBERG_S3_SECRET=s3_settings['aws_secret_access_key'],
    )


def host_env(iceberg_uri, s3_settings):  # noqa: F811
    """The same catalog and MinIO from the tests' side."""
    return dict(
        ICEBERG_URI=iceberg_uri,
        ICEBERG_S3_ENDPOINT=s3_settings['endpoint_url'],
        ICEBERG_S3_KEY=s3_settings['aws_access_key_id'],
        ICEBERG_S3_SECRET=s3_settings['aws_secret_access_key'],
    )


def with_sink(project, pipeline, code):
    from mage_ai.data_preparation.models.pipeline import Pipeline

    block = pipeline.get_block(f'{pipeline.uuid}_sink')
    Path(block.file_path).write_text(textwrap.dedent(code))
    return Pipeline.get(pipeline.uuid, repo_path=project)


def started(project, pipeline, spark_remote, environ):
    from mage_ai.pipeline_services import spark_stream
    from mage_ai.pipeline_services.runtime import spark_runner

    plan = spark_stream.plan(project, pipeline.uuid)
    checkpoint = f'/checkpoints/{uuid.uuid4().hex}'
    spark, query = spark_runner.start(plan, spark_remote, checkpoint, environ=environ)
    return plan, checkpoint, spark, query


def wait_for_rows(count, want, timeout=180):
    deadline = time.time() + timeout
    found = None
    while time.time() < deadline:
        found = count()
        if found >= want:
            return found
        time.sleep(1)
    raise AssertionError(f'{found} rows of {want} after {timeout} s')


def replayed(plan, checkpoint, spark, environ, batch):
    """Writes the batch `batch` twice through the query's own foreachBatch function."""
    from mage_ai.pipeline_services.runtime import spark_runner

    targets = [(s['after'], spark_runner.sink_target(s, plan, environ)) for s in plan['sinks']]
    write = spark_runner.write_batch(targets, checkpoint)
    after = plan['sinks'][0]['after']
    rows = [(after, None, json.dumps(dict(id=i, amount=i, doubled=2 * i)).encode(), None)
            for i in (1001, 1002)]
    frame = spark.createDataFrame(rows, spark_runner.OUTPUT_SCHEMA)
    for _ in range(2):
        write(frame, batch)


def test_a_stream_on_spark_creates_an_iceberg_table_and_a_batch_lands_once(
    kafka_bootstrap, spark_remote, mage_project, stream_pipeline, topics,  # noqa: F811
    spark_iceberg_env, iceberg_uri, s3_settings,  # noqa: F811
):
    pipeline, _ = stream_pipeline
    table = f'it.spark_{uuid.uuid4().hex[:8]}'
    pipeline = with_sink(mage_project, pipeline, ICEBERG_SINK % dict(table=table))
    produce(kafka_bootstrap, topics[0], range(40))
    plan, checkpoint, spark, query = started(mage_project, pipeline, spark_remote,
                                             spark_iceberg_env)
    reader = catalog(host_env(iceberg_uri, s3_settings))

    def rows():
        try:
            return reader.load_table(table).scan().to_arrow().to_pylist()
        except Exception:
            return []

    try:
        kept = expected(range(40))
        wait_for_rows(lambda: len(rows()), len(kept))
        assert sorted((r['id'], int(r['doubled'])) for r in rows()) == kept
        loaded = reader.load_table(table)
        assert [f.name for f in loaded.schema().fields] == ['id', 'amount', 'doubled']
        assert str(loaded.schema().find_field('amount').field_type) == 'decimal(12, 2)'
        assert [f.name for f in loaded.spec().fields] == ['id_bucket']
        summaries = [s.summary.additional_properties for s in loaded.snapshots()]
        assert {s.get('mageml.stream') for s in summaries} == {f'{pipeline.uuid}_sink'}
    finally:
        query.stop()
    replayed(plan, checkpoint, spark, spark_iceberg_env, batch=1000)
    ids = [r['id'] for r in rows()]
    assert ids.count(1001) == 1 and ids.count(1002) == 1, ids


def test_a_stream_on_spark_creates_a_delta_table_and_a_batch_lands_once(
    kafka_bootstrap, spark_remote, mage_project, stream_pipeline, topics,  # noqa: F811
):
    pipeline, _ = stream_pipeline
    path = f'/tmp/mageml-delta/{uuid.uuid4().hex[:8]}'
    pipeline = with_sink(mage_project, pipeline, DELTA_SINK % dict(table=path))
    produce(kafka_bootstrap, topics[0], range(40))
    plan, checkpoint, spark, query = started(mage_project, pipeline, spark_remote,
                                             SPARK_ENVIRON)

    def rows():
        try:
            return spark.read.format('delta').load(path).collect()
        except Exception:
            return []

    try:
        kept = expected(range(40))
        wait_for_rows(lambda: len(rows()), len(kept))
        assert sorted((r['id'], int(r['doubled'])) for r in rows()) == kept
        schema = spark.read.format('delta').load(path).schema
        assert [(f.name, f.dataType.simpleString()) for f in schema.fields] == [
            ('id', 'bigint'), ('amount', 'decimal(12,2)'), ('doubled', 'bigint'),
        ]
    finally:
        query.stop()
    replayed(plan, checkpoint, spark, SPARK_ENVIRON, batch=1000)
    ids = [r['id'] for r in rows()]
    assert ids.count(1001) == 1 and ids.count(1002) == 1, ids

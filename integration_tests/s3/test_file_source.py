"""
The file source on S3 (MinIO): CSV, JSON lines and Parquet objects under dated prefixes are
read once each, in the order they landed, through a Python block into JSON-lines objects in
another prefix. A restart finds only the objects that landed while it was stopped, and a
pattern leaves the others alone.
"""
import io
import json
import textwrap
import time
import uuid
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from integration_tests.exported_services import (
    RunningService,
    export_service,
    stream_service_binary,
)
from integration_tests.kafka.test_stream_conformance import wait_for

TRANSFORM = '''
from typing import Dict, List


@transformer
def tag(rows: List[Dict], *args, **kwargs) -> List[Dict]:
    return [dict(row, seen=True) for row in rows]
'''


def make_pipeline(project, bucket):
    from mage_ai.data_preparation.models.block import Block
    from mage_ai.data_preparation.models.constants import PipelineType
    from mage_ai.data_preparation.models.pipeline import Pipeline

    name = f'file_source_{uuid.uuid4().hex[:8]}'
    pipeline = Pipeline.create(name, pipeline_type=PipelineType.STREAMING, repo_path=project)

    def add(suffix, kind, code, language, upstream=()):
        block = Block.create(f'{name}_{suffix}', kind, project, language=language,
                             pipeline=pipeline)
        Path(block.file_path).write_text(textwrap.dedent(code))
        pipeline.add_block(block, upstream_block_uuids=[b.uuid for b in upstream])
        return block

    source = add('landing', 'data_loader', f'''
        connector_type: object_storage
        url: s3://{bucket}/landing
        pattern: "2026/*/*"
        settle_seconds: 0
        poll_seconds: 0.3
        file_column: source_file
    ''', 'yaml')
    tag = add('tag', 'transformer', TRANSFORM, 'python', [source])
    add('out', 'data_exporter', f'''
        connector_type: object_storage
        url: s3://{bucket}/out
        format: jsonl
    ''', 'yaml', [tag])
    return pipeline


def parquet(rows):
    out = io.BytesIO()
    pq.write_table(pa.Table.from_pylist(rows), out)
    return out.getvalue()


def put(s3, bucket, key, body):
    s3.put_object(Bucket=bucket, Key=f'landing/{key}', Body=body)
    # Objects found in one listing are read by their time, to the second on MinIO.
    time.sleep(1.1)


def written(s3, bucket):
    rows = []
    for page in s3.get_paginator('list_objects_v2').paginate(Bucket=bucket, Prefix='out/'):
        for item in page.get('Contents', []):
            body = s3.get_object(Bucket=bucket, Key=item['Key'])['Body'].read()
            rows.extend(json.loads(line) for line in body.splitlines() if line.strip())
    return rows


def test_objects_are_read_once_each_across_a_restart(
    mage_project, tmp_path, s3, s3_settings, bucket,
):
    put(s3, bucket, '2026/01/a.csv', b'id,amount,name\n1,2.5,ana\n2,3,bo\n')
    put(s3, bucket, '2026/01/b.jsonl', b'{"id": 3, "name": "cy"}\n{"id": 4, "name": "di"}\n')
    put(s3, bucket, '2026/02/c.parquet', parquet([dict(id=5, name='ed', big=2**40)]))
    # Outside the pattern: a folder too deep, and another year.
    put(s3, bucket, '2026/02/deep/x.csv', b'id\n99\n')
    put(s3, bucket, '2025/12/old.csv', b'id\n98\n')

    pipeline = make_pipeline(mage_project, bucket)
    env = dict(
        AWS_ACCESS_KEY_ID=s3_settings['aws_access_key_id'],
        AWS_SECRET_ACCESS_KEY=s3_settings['aws_secret_access_key'],
        AWS_REGION='us-east-1', AWS_ENDPOINT_URL=s3_settings['endpoint_url'],
        AWS_ALLOW_HTTP='true',
    )
    service = None
    try:
        directory = export_service(mage_project, pipeline.uuid, tmp_path / 'service')
        binary = stream_service_binary()
        service = RunningService(binary, directory, tmp_path / 'data', **env)
        service.start()
        wait_for(lambda: len(written(s3, bucket)) >= 5, timeout=120)
        service.stop()

        rows = sorted(written(s3, bucket), key=lambda r: r['id'])
        assert [r['id'] for r in rows] == [1, 2, 3, 4, 5]
        assert rows[0] == dict(id=1, amount=2.5, name='ana', seen=True,
                               source_file='landing/2026/01/a.csv')
        assert rows[1]['amount'] == 3.0
        assert rows[4]['big'] == 2**40
        assert rows[4]['source_file'] == 'landing/2026/02/c.parquet'

        # Landed while the service was stopped: read at the next start, the others not again.
        put(s3, bucket, '2026/03/d.jsonl', b'{"id": 6}\n')
        service = RunningService(binary, directory, tmp_path / 'data', **env)
        service.start()
        wait_for(lambda: len(written(s3, bucket)) >= 6, timeout=120)
        put(s3, bucket, '2026/03/e.csv', b'id\n7\n')
        wait_for(lambda: len(written(s3, bucket)) >= 7, timeout=120)
        time.sleep(2)
        ids = sorted(r['id'] for r in written(s3, bucket))
        assert ids == [1, 2, 3, 4, 5, 6, 7], ids
    except AssertionError:
        if service and service.log.is_file():
            print(service.log.read_text()[-6000:])
        raise
    finally:
        if service and service.process and service.process.poll() is None:
            service.stop()
        pipeline.delete()

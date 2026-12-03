"""
The Azure Blob Storage Singer source (`mage-service singer source azure_blob_storage`,
ADR-0050) against Azurite, in CI. One stream, named after the first blob's folders and typed
by it; a sync reads every blob under the prefix. Its CSV and Parquet values are the S3
source's: compared with what the Python S3 source wrote for the same Parquet file
(singer_expected/amazon_s3_source.json), as both Python sources read files the same way.
"""
import json
import subprocess

from integration_tests.postgres.test_integrations import singer_binary
from integration_tests.s3.test_singer_source_parity import number, parquet_bytes
from integration_tests.singer_expected import expected


def run(config, arguments, timeout=300):
    return subprocess.run([str(singer_binary()), 'singer', 'source', 'azure_blob_storage',
                           '--config_json', json.dumps(config), *map(str, arguments)],
                          capture_output=True, text=True, timeout=timeout)


def selected_catalog(config, tmp_path):
    found = run(config, ['--discover'])
    assert found.returncode == 0, found.stdout[-3000:] + found.stderr[-3000:]
    catalog = json.loads(found.stdout[found.stdout.index('{'):found.stdout.rindex('}') + 1])
    for entry in catalog['streams']:
        for item in entry['metadata']:
            item['metadata']['selected'] = True
    path = tmp_path / 'catalog.json'
    path.write_text(json.dumps(catalog))
    return catalog, path


def record_lines(result):
    assert result.returncode == 0, result.stdout[-3000:] + result.stderr[-3000:]
    return [json.loads(line, parse_float=number, parse_int=number)
            for line in result.stdout.splitlines() if line.startswith('{"type": "RECORD"')]


def test_one_stream_of_every_blob(azure_container, tmp_path):
    connection, container = azure_container
    container.upload_blob('lake/orders/a.csv', b'n,s\n1,x\n')
    container.upload_blob('lake/orders/b.csv', b'n,s,extra\n2,y,e\n')
    container.upload_blob('lake/other/c.csv', b'n\n3\n')
    container.upload_blob('lake/zz.txt', b'n\n9\n')
    container.upload_blob('elsewhere/d.csv', b'n\n4\n')
    config = dict(connection_string=connection, container_name=container.container_name,
                  prefix='lake/')
    catalog, path = selected_catalog(config, tmp_path)
    [stream] = catalog['streams']
    assert stream['tap_stream_id'] == 'lake_orders'
    assert stream['schema']['properties'] == {'n': {'type': ['null', 'integer']},
                                              's': {'type': ['null', 'string']}}
    records = [r['record'] for r in record_lines(run(config, ['--catalog', path]))]
    assert records == [{'n': '#number:1', 's': 'x'}, {'n': '#number:2', 's': 'y'},
                       {'n': '#number:3', 's': None}]


def test_parquet_values_are_the_s3_sources(azure_container, tmp_path):
    connection, container = azure_container
    container.upload_blob('typed/part-0.parquet', parquet_bytes())
    config = dict(connection_string=connection, container_name=container.container_name,
                  prefix='typed/')
    catalog, path = selected_catalog(config, tmp_path)
    records = [r['record'] for r in record_lines(run(config, ['--catalog', path]))]
    recorded = expected('amazon_s3_source', 'parquet_types', None)
    want = [json.loads(line)['record'] for line in recorded['lines']
            if json.loads(line)['type'] == 'RECORD']
    for record in want:
        record.pop('_s3_last_modified')
    assert records == want
    properties = dict(recorded['catalog'][0]['schema']['properties'])
    properties.pop('_s3_last_modified')
    assert catalog['streams'][0]['schema']['properties'] == properties


def test_samples_and_the_connection_test(azure_container, tmp_path):
    connection, container = azure_container
    container.upload_blob('s/1.csv', b'n,s\n1,x\n2,\n')
    config = dict(connection_string=connection, container_name=container.container_name,
                  prefix='s/')
    catalog, path = selected_catalog(config, tmp_path)
    stream = catalog['streams'][0]['tap_stream_id']
    sample = run(config, ['--catalog', path, '--load_sample_data', '--selected_streams_json',
                          json.dumps([stream])])
    assert sample.returncode == 0, sample.stderr[-3000:]
    [line] = [json.loads(line) for line in sample.stdout.splitlines() if 'SAMPLE_DATA' in line]
    assert json.loads(line['sample_data']) == {'n': {'0': 1, '1': 2}, 's': {'0': 'x', '1': None}}

    assert run(config, ['--test_connection']).returncode == 0
    missing = run(dict(config, container_name=f'{container.container_name}x'),
                  ['--test_connection'])
    assert missing.returncode != 0
    no_connection = run(dict(container_name='c'), ['--test_connection'])
    assert 'needs connection_string' in no_connection.stdout + no_connection.stderr

"""
The Google Cloud Storage Singer source (`mage-service singer source google_cloud_storage`,
ADR-0050) against what MageML's Python source wrote for the same objects and catalog, in
fake-gcs-server (recorded in singer_expected/google_cloud_storage_source.json while it
existed): the discovered catalog, and every SCHEMA and RECORD line with its keys sorted and
its numbers as their text.

A stream per object whose name ends in the config's file type, named after the object
without its extension; a sync reads every object of the stream's name, whatever its type.
Parquet's values as in the S3 source's tests. Each stream is synced on its own, as Mage
runs them: the Python source wrote every selected stream's objects into each stream when
several were selected, and decoded Latin-1 as another encoding (test_singer_source.py).
"""
import json
import subprocess
import sys
from pathlib import Path

from integration_tests.postgres.test_integrations import singer_binary
from integration_tests.s3.test_singer_source_parity import number, parquet_bytes
from integration_tests.singer_expected import expected

SOURCE = (Path(__file__).resolve().parents[2] / 'mage_integrations' / 'mage_integrations'
          / 'sources' / 'google_cloud_storage' / '__init__.py')


def run(program, config, arguments, timeout=600):
    command = ([sys.executable, str(SOURCE)] if program == 'python'
               else [str(singer_binary()), 'singer', 'source', 'google_cloud_storage'])
    return subprocess.run([*command, '--config_json', json.dumps(config), *arguments],
                          capture_output=True, text=True, timeout=timeout)


def data_lines(result):
    assert result.returncode == 0, result.stdout[-3000:] + result.stderr[-3000:]
    return [json.dumps(json.loads(line, parse_float=number, parse_int=number,
                                  parse_constant=number), sort_keys=True, ensure_ascii=False)
            for line in result.stdout.splitlines()
            if line.startswith(('{"type": "SCHEMA"', '{"type": "RECORD"', '{"type": "STATE"'))]


def discovered(program, config):
    found = run(program, config, ['--discover'])
    assert found.returncode == 0, found.stdout[-3000:] + found.stderr[-3000:]
    text = found.stdout
    return json.loads(text[text.index('{'):text.rindex('}') + 1])


def sync(program, config, tmp_path):
    catalog = discovered(program, config)
    for entry in catalog['streams']:
        for item in entry['metadata']:
            item['metadata']['selected'] = True
    path = tmp_path / f'catalog_{program}.json'
    path.write_text(json.dumps(catalog))
    lines = {}
    for entry in catalog['streams']:
        name = entry['tap_stream_id']
        lines[name] = data_lines(run(program, config, ['--catalog', str(path),
                                                       '--selected_streams_json',
                                                       json.dumps([name])]))
    return dict(catalog=catalog['streams'], lines=lines)


def check(key, compute):
    want = expected('google_cloud_storage_source', key, lambda: compute('python'))
    assert compute('rust') == want


def put(bucket, name, body):
    bucket.blob(name).upload_from_string(body)


def test_streams_by_object(gcs, tmp_path):
    put(gcs, 'data/orders.v2.csv', b'n,s\n1,x\n2,"y,z"\n')
    put(gcs, 'data/items.csv', b'id,price\n7,0.5\n8,\n')
    put(gcs, 'data/empty.csv', b'')
    put(gcs, 'data/notes.txt', b'n\n9\n')
    put(gcs, 'typed.parquet', parquet_bytes())
    # The same name as a CSV object: read with it.
    put(gcs, 'data/items.parquet', parquet_bytes())

    def compute(program):
        return dict(
            csv=sync(program, dict(bucket=gcs.name, file_type='csv', prefix=''), tmp_path),
            parquet=sync(program, dict(bucket=gcs.name, file_type='parquet', prefix=''),
                         tmp_path),
            partial_prefix=sync(program, dict(bucket=gcs.name, file_type='csv',
                                              prefix='data/or'), tmp_path),
        )

    check('streams_by_object', compute)


def test_counts_and_samples(gcs, tmp_path):
    put(gcs, 's.csv', b'n,s\n1,x\n2,\n')
    config = dict(bucket=gcs.name, file_type='csv', prefix='')

    def compute(program):
        catalog = discovered(program, config)
        for item in catalog['streams'][0]['metadata']:
            item['metadata']['selected'] = True
        path = tmp_path / f'catalog_{program}.json'
        path.write_text(json.dumps(catalog))
        counts = run(program, config, ['--catalog', str(path), '--count_records',
                                       '--selected_streams_json', '["s"]'])
        sample = run(program, config, ['--catalog', str(path), '--load_sample_data',
                                       '--selected_streams_json', '["s"]'])
        assert sample.returncode == 0, sample.stderr[-3000:]
        return dict(counts=json.loads(next(line for line in counts.stdout.splitlines()
                                           if line.startswith('['))),
                    samples=[json.loads(line) for line in sample.stdout.splitlines()
                             if '"SAMPLE_DATA"' in line])

    check('counts_and_samples', compute)


def test_the_connection_test(gcs):
    def compute(program):
        good = run(program, dict(bucket=gcs.name, file_type='csv'), ['--test_connection'])
        missing = run(program, dict(bucket=f'{gcs.name}-missing', file_type='csv'),
                      ['--test_connection'])
        return dict(good=good.returncode, missing=missing.returncode != 0)

    check('connection_test', compute)

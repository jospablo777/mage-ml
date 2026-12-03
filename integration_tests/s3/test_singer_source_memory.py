"""
The object storage sources read an object a chunk at a time: a CSV or Parquet object of
128 MB is discovered and synced in much less memory than its size (the objects were read
whole before). The S3 source stands for the GCS and Azure ones, which read through the same
code.
"""
import json
import subprocess

import pyarrow as pa
import pyarrow.parquet as pq

from integration_tests.peak_memory import peak_memory
from integration_tests.postgres.test_integrations import singer_binary

ROWS = 1_000_000
PAD = 'x' * 110
# Far below the objects' 128 MB: 40 MB measured for the CSV, 53 MB for the Parquet.
LIMIT = 80 * 2**20


def command(config, *arguments):
    return [singer_binary(), 'singer', 'source', 'amazon_s3',
            '--config_json', json.dumps(config), *arguments]


def measured(config, tmp_path):
    """Discovery and a sync of every stream; the larger peak of the two."""
    code, discovery_peak, error = peak_memory(command(config, '--discover'))
    assert code == 0, error[-3000:]
    # The catalog, from a second discovery whose output is kept.
    found = subprocess.run(command(config, '--discover'), capture_output=True, text=True,
                           timeout=600)
    catalog = json.loads(found.stdout[found.stdout.index('{'):found.stdout.rindex('}') + 1])
    for entry in catalog['streams']:
        for item in entry['metadata']:
            item['metadata']['selected'] = True
    path = tmp_path / 'catalog.json'
    path.write_text(json.dumps(catalog))
    code, sync_peak, error = peak_memory(command(config, '--catalog', str(path)))
    assert code == 0, error[-3000:]
    return max(discovery_peak, sync_peak)


def test_a_large_csv_object_is_read_in_bounded_memory(connector_config, s3, bucket,
                                                       tmp_path):
    local = tmp_path / 'big.csv'
    with local.open('w') as out:
        out.write('id,pad,half\n')
        for start in range(0, ROWS, 50_000):
            out.write(''.join(f'{i},{PAD},{i / 2}\n' for i in range(start, start + 50_000)))
    assert local.stat().st_size > 120 * 2**20
    s3.upload_file(str(local), bucket, 'big/1.csv')
    peak = measured(dict(connector_config, prefix='big/'), tmp_path)
    assert peak < LIMIT, f'peak memory {peak / 2**20:.0f} MB'


def test_a_large_parquet_object_is_read_in_bounded_memory(connector_config, s3, bucket,
                                                           tmp_path):
    table = pa.table({
        'id': pa.array(range(ROWS), pa.int64()),
        'pad': pa.array([PAD] * ROWS, pa.string()),
    })
    local = tmp_path / 'big.parquet'
    # Uncompressed, in row groups of 50,000 rows: about 6 MB each.
    pq.write_table(table, local, compression='NONE', row_group_size=50_000,
                   use_dictionary=False)
    del table
    assert local.stat().st_size > 100 * 2**20
    s3.upload_file(str(local), bucket, 'big/1.parquet')
    peak = measured(dict(connector_config, prefix='big/', file_type='parquet'), tmp_path)
    assert peak < LIMIT, f'peak memory {peak / 2**20:.0f} MB'

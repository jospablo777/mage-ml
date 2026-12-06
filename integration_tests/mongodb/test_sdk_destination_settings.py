"""
singer-sdk settings the engine's sdk destinations do not read are refused by name, before
any connection: stream_maps (singer-sdk's inline mappings) in ClickHouse, MongoDB,
Elasticsearch and OpenSearch. MongoDB and the search destinations ignored them, so records
reached the destination unmapped.
"""
import json
import subprocess

import pytest

from integration_tests.postgres.test_integrations import singer_binary


@pytest.mark.parametrize('name, config', [
    ('clickhouse', {'sqlalchemy_url': 'clickhouse://127.0.0.1:1/db'}),
    ('mongodb', {'connection_string': 'mongodb://127.0.0.1:1', 'db_name': 'db'}),
    ('elasticsearch', {'host': '127.0.0.1', 'port': 1}),
    ('opensearch', {'host': '127.0.0.1', 'port': 1}),
])
def test_stream_maps_are_refused_by_name(name, config, tmp_path):
    lines = tmp_path / 'input.jsonl'
    lines.write_text('{"type": "SCHEMA", "stream": "s", "schema": {"properties": {}}}\n')
    result = subprocess.run(
        [str(singer_binary()), 'singer', 'destination', name, '--config_json',
         json.dumps(dict(config, stream_maps={'s': {'secret': None}})),
         '--input_file_path', str(lines)],
        capture_output=True, text=True, timeout=120)
    assert result.returncode != 0
    assert 'stream_maps (singer-sdk\'s inline mappings) are not read by the engine' in \
        result.stdout + result.stderr

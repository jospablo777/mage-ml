"""
The MongoDB Singer source on the engine beyond what the Python program's recordings cover:
LOG_BASED refused with a reason (the Python program failed on it), a connection URI as the
host, the lines written into --output_file_path, and the connection test.
"""
import json
import subprocess

from integration_tests.mongodb.test_integrations import (
    discover,
    host_and_port,
    select,
    source_command,
)


def run(arguments):
    return subprocess.run([*source_command(), *map(str, arguments)], capture_output=True,
                          text=True, timeout=120)


def test_log_based_is_refused_with_its_reason(mongodb_url, mongo, tmp_path):
    mongo['s'].insert_one({'n': 1})
    config, catalog = discover(mongodb_url, mongo.name, tmp_path)
    result = run(['--config', config, '--catalog', select(catalog, tmp_path, 'LOG_BASED')])
    assert result.returncode != 0
    assert 'LOG_BASED replication from MongoDB is not supported' in (
        result.stdout + result.stderr)


def test_a_connection_uri_as_the_host(mongodb_url, mongo, tmp_path):
    mongo['s'].insert_many([{'n': i} for i in range(3)])
    host, port = host_and_port(mongodb_url)
    config = tmp_path / 'uri.json'
    config.write_text(json.dumps(dict(
        host=f'mongodb://{host}:{port}/?directConnection=true', database=mongo.name)))
    result = run(['--config', config, '--discover'])
    assert result.returncode == 0, result.stderr[-2000:]
    catalog = json.loads(result.stdout[result.stdout.index('{'):result.stdout.rindex('}') + 1])
    assert [s['tap_stream_id'] for s in catalog['streams']] == ['s']


def test_lines_go_into_the_output_file(mongodb_url, mongo, tmp_path):
    """As Mage runs the source: the lines into the file, the logs on standard output."""
    mongo['s'].insert_many([{'n': i} for i in range(2500)])
    config, catalog = discover(mongodb_url, mongo.name, tmp_path)
    output = tmp_path / 'lines.jsonl'
    result = run(['--config', config, '--catalog', select(catalog, tmp_path),
                  '--output_file_path', output, '--log_to_stdout', '1'])
    assert result.returncode == 0, result.stdout[-2000:]
    lines = [json.loads(line) for line in output.read_text().splitlines()]
    kinds = [line['type'] for line in lines]
    assert kinds.count('RECORD') == 2500
    # A STATE every 1,000 documents, as the Python tap wrote them.
    assert kinds.count('STATE') == 2 + 1 + 2
    assert '"RECORD"' not in result.stdout
    assert 'Sync for stream s completed.' in result.stdout


def test_the_connection_test(mongodb_url, mongo, tmp_path):
    config, _ = discover(mongodb_url, mongo.name, tmp_path)
    assert run(['--config', config, '--test_connection']).returncode == 0
    broken = tmp_path / 'broken.json'
    broken.write_text(json.dumps(dict(host='127.0.0.1', port=1, database='x',
                                      direct_connection='true')))
    failed = run(['--config', broken, '--test_connection'])
    assert failed.returncode != 0

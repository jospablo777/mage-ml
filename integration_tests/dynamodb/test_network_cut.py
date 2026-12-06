"""
The DynamoDB source through a network cut (integration_tests/network_cut.py), against
DynamoDB Local: every connection reset for a second in the middle of the scan. Its output
is the same as an uninterrupted scan's.
"""
import json

from integration_tests.dynamodb.test_singer_source import (
    discover,
    run,
    select,
    settings,
)
from integration_tests.network_cut import proxied, run_through_cut
from integration_tests.postgres.test_integrations import singer_binary

# 60,000 items took DynamoDB Local past its memory in CI (killed, exit 137, with every later
# DynamoDB test skipped); 20,000 at 2 MB a second through the proxy still scan for seconds.
ROWS = 20_000


def test_the_scan_reads_every_item_once_through_a_cut(toxiproxy_url, dynamodb, dynamodb_url,
                                                      tmp_path):
    table = dynamodb.make_table('cut', [('id', 'HASH')], [('id', 'N')])
    for start in range(0, ROWS, 25):
        dynamodb.batch_write_item(RequestItems={table: [
            dict(PutRequest=dict(Item=dict(id=dict(N=str(i)), v=dict(S='y' * 200))))
            for i in range(start, start + 25)]})
    catalog = select(discover(settings(dynamodb_url), [table]), tmp_path / 'catalog.json')
    whole = run(settings(dynamodb_url), ['--catalog', catalog])
    assert whole.returncode == 0, whole.stderr[-2000:]
    with proxied(toxiproxy_url, 'dynamodb:8000', rate_kb=2000) as (proxy, host, port):
        result, during = run_through_cut(
            [singer_binary(), 'singer', 'source', 'dynamodb', '--config_json',
             json.dumps(settings(f'http://{host}:{port}')), '--catalog', catalog],
            # The records come out at the end (buffered): the cut goes by the clock.
            toxiproxy_url, proxy, after=0.8)
    assert during, 'the scan ended before the cut: scan more items'
    assert result.returncode == 0, result.stdout[-3000:] + result.stderr[-2000:]

    def ids(text):
        return sorted(int(json.loads(line)['record']['id']) for line in text.splitlines()
                      if line.startswith('{"type": "RECORD"'))

    assert ids(result.stdout) == ids(whole.stdout) == list(range(ROWS))

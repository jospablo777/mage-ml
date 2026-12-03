"""
The Amplitude Singer destination (`mage-service singer destination amplitude`, ADR-0050)
against a local server that answers as the Batch Event Upload API does
(mage_ai.tests.io.fixtures_amplitude): the Python program's tests, run on the engine, which
replaced it. Events once however often a sync runs, user properties, a stream that says
nothing of its events, the connection test, and a time that is not one.
"""
import json
import subprocess

from integration_tests.postgres.test_integrations import singer_binary
from mage_ai.tests.io.fixtures_amplitude import API_KEY, FakeAmplitude

ORDERS = dict(
    schema=dict(type='object', properties=dict(
        order_id=dict(type=['integer']),
        customer_id=dict(type=['string']),
        created_at=dict(type=['string'], format='date-time'),
        amount=dict(type=['null', 'number']),
        status=dict(type=['null', 'string']),
    )),
    key_properties=['order_id'],
)
STREAMS = {
    'orders': {'event_type': 'Order Completed', 'time': 'created_at', 'user_id': 'customer_id'},
}
SCORES = dict(
    schema=dict(type='object', properties=dict(
        user_id=dict(type=['string']),
        churn_risk=dict(type=['null', 'number']),
        segment=dict(type=['null', 'string']),
    )),
    key_properties=['user_id'],
)


def messages(stream, spec, records, bookmark=None):
    lines = [dict(type='SCHEMA', stream=stream, **spec)]
    lines += [dict(type='RECORD', stream=stream, record=record) for record in records]
    if bookmark:
        lines.append(dict(type='STATE', value=dict(bookmarks={stream: bookmark})))
    return ''.join(json.dumps(line) + '\n' for line in lines)


def run(config, arguments, text=None, tmp_path=None):
    command = [str(singer_binary()), 'singer', 'destination', 'amplitude', '--config_json',
               json.dumps(config), *arguments]
    if text is not None:
        source = tmp_path / f'input_{len(list(tmp_path.glob("input_*")))}.jsonl'
        source.write_text(text)
        command += ['--input_file_path', str(source), '--state', str(tmp_path / 'state.json')]
    return subprocess.run(command, capture_output=True, text=True, timeout=120)


def sync(fake, text, tmp_path, **config):
    result = run(dict(api_key=API_KEY, host=fake.url, **config), [], text, tmp_path)
    state = tmp_path / 'state.json'
    return result, (json.loads(state.read_text()) if state.exists() else None)


def order(order_id, status='paid'):
    return dict(order_id=order_id, customer_id=f'customer-{order_id}',
                created_at='2024-06-01T10:00:00+00:00', amount=19.5, status=status)


def test_rows_become_events_once_however_often_the_sync_runs(tmp_path):
    with FakeAmplitude() as fake:
        text = messages('orders', ORDERS, [order(n) for n in range(1, 4)], {'order_id': 3})
        result, state = sync(fake, text, tmp_path, streams=STREAMS)
        assert result.returncode == 0, result.stdout[-3000:] + result.stderr[-3000:]
        assert state == {'bookmarks': {'orders': {'order_id': 3}}}
        assert len(fake.uploaded) == 3
        first = fake.uploaded[0]
        assert first['event_type'] == 'Order Completed'
        assert first['time'] == 1717236000000
        assert first['user_id'] == 'customer-1'
        assert first['event_properties'] == {'order_id': 1, 'amount': 19.5, 'status': 'paid'}

        # The same orders again, one changed: keyed by order_id, nothing is added.
        again = [order(1, status='refunded'), order(2), order(3)]
        result, _ = sync(fake, messages('orders', ORDERS, again), tmp_path, streams=STREAMS)
        assert result.returncode == 0, result.stdout[-3000:]
        assert len(fake.uploaded) == 3


def test_user_property_streams_set_properties(tmp_path):
    with FakeAmplitude() as fake:
        rows = [dict(user_id='user-1', churn_risk=0.8, segment='at risk'),
                dict(user_id='user-2', churn_risk=0.1, segment=None)]
        result, _ = sync(fake, messages('scores', SCORES, rows), tmp_path,
                         streams={'scores': {'user_properties': True}})
        assert result.returncode == 0, result.stdout[-3000:]
        assert fake.users == {'user-1': {'churn_risk': 0.8, 'segment': 'at risk'},
                              'user-2': {'churn_risk': 0.1}}


def test_a_stream_without_event_type_says_what_to_set(tmp_path):
    with FakeAmplitude() as fake:
        result, _ = sync(fake, messages('orders', ORDERS, [order(1)], {'order_id': 1}), tmp_path)
        assert result.returncode != 0
        output = result.stdout + result.stderr
        assert 'event_type: Order Completed' in output
        assert 'user_properties: true' in output
        assert fake.uploaded == []


def test_the_connection_test_checks_the_key():
    with FakeAmplitude() as fake:
        good = run(dict(api_key=API_KEY, host=fake.url), ['--test_connection'])
        assert good.returncode == 0, good.stdout[-3000:]
        wrong = run(dict(api_key='wrong-key', host=fake.url), ['--test_connection'])
        assert wrong.returncode != 0
        assert 'API key' in wrong.stdout + wrong.stderr


def test_a_time_that_is_not_one_fails_the_batch_before_anything_is_sent(tmp_path):
    with FakeAmplitude() as fake:
        bad = [order(1), dict(order(2), created_at='yesterday')]
        result, _ = sync(fake, messages('orders', ORDERS, bad), tmp_path, streams=STREAMS)
        assert result.returncode != 0
        assert fake.uploaded == []

"""
The Rust Kafka Singer destination (`mage-service singer destination kafka`, ADR-0050)
against the Python one it replaces: the same lines into two topics, and every message
compared by partition, order, key and value (their `_mage_created_at` and
`_mage_updated_at` aside, which hold the run's time). Odd values and keys, small batches,
failures; a broker that comes up after the destination started.
"""
import json
import os
import subprocess
import sys
import threading
import time
import uuid

import pytest

from integration_tests.exported_services import stream_service_binary
from integration_tests.kafka.test_integrations import DESTINATION

INTERNAL = ('_mage_created_at', '_mage_updated_at')


def command(program, config, input_path, state_path):
    arguments = ['--config_json', json.dumps(config), '--input_file_path', str(input_path),
                 '--state', str(state_path)]
    if program == 'python':
        return [sys.executable, str(DESTINATION), *arguments]
    return [str(stream_service_binary()), 'singer', 'destination', 'kafka', '--log_to_stdout',
            '1', *arguments]


def write(program, kafka_bootstrap, topic, lines, tmp_path, **extra):
    folder = tmp_path / f'{program}_{topic}'
    folder.mkdir(parents=True, exist_ok=True)
    input_path = folder / 'input.jsonl'
    input_path.write_text('\n'.join(lines) + '\n')
    state_path = folder / 'state.json'
    config = dict(bootstrap_server=kafka_bootstrap, topic=topic, **extra)
    result = subprocess.run(command(program, config, input_path, state_path),
                            capture_output=True, text=True, timeout=600)
    state = state_path.read_text() if state_path.exists() else None
    return result.returncode, state, result.stdout + result.stderr


def new_topic(kafka_bootstrap, partitions=3):
    from kafka.admin import KafkaAdminClient, NewTopic

    name = f'it_{uuid.uuid4().hex[:12]}'
    admin = KafkaAdminClient(bootstrap_servers=kafka_bootstrap)
    admin.create_topics([NewTopic(name, num_partitions=partitions, replication_factor=1)])
    admin.close()
    return name


def consumed(kafka_bootstrap, topic):
    """Messages by partition, in order: (key, value without the run's times)."""
    from kafka import KafkaConsumer

    consumer = KafkaConsumer(topic, bootstrap_servers=kafka_bootstrap,
                             auto_offset_reset='earliest', consumer_timeout_ms=4000)
    found = {}
    for message in consumer:
        value = message.value.decode()
        parsed = json.loads(value)
        times = [parsed.pop(column, None) for column in INTERNAL]
        assert all(isinstance(t, str) and len(t) == 26 for t in times), value
        found.setdefault(message.partition, []).append((message.key, value[:value.find(
            ', "_mage_created_at"')] if '"_mage_created_at"' in value else value, parsed))
    consumer.close()
    return found


def both(kafka_bootstrap, lines, tmp_path, partitions=3, **extra):
    topics = new_topic(kafka_bootstrap, partitions), new_topic(kafka_bootstrap, partitions)
    python = write('python', kafka_bootstrap, topics[0], lines, tmp_path, **extra)
    rust = write('rust', kafka_bootstrap, topics[1], lines, tmp_path, **extra)
    return (python, consumed(kafka_bootstrap, topics[0])), (rust, consumed(kafka_bootstrap,
                                                                          topics[1]))


def assert_same(python, rust, messages=None):
    ((py_code, py_state, py_out), py_messages), ((rs_code, rs_state, rs_out), rs_messages) = \
        python, rust
    assert py_code == 0, py_out[-3000:]
    assert rs_code == 0, rs_out[-3000:]
    assert rs_messages == py_messages
    if messages is not None:
        assert sum(len(m) for m in py_messages.values()) == messages
    assert (json.loads(rs_state) if rs_state else None) == \
        (json.loads(py_state) if py_state else None)


def schema_line(stream, properties, **extra):
    return json.dumps(dict(type='SCHEMA', stream=stream, schema=dict(properties=properties),
                           **extra))


def record(stream, **values):
    return json.dumps(dict(type='RECORD', stream=stream, record=values))


def state(stream, **bookmark):
    return json.dumps(dict(type='STATE', value=dict(bookmarks={stream: bookmark})))


def test_keyed_records_land_in_the_same_partitions(kafka_bootstrap, tmp_path):
    lines = [schema_line('s', {'id': {'type': ['integer']}, 'v': {'type': ['string']}},
                         key_properties=['id'])]
    lines += [record('s', id=i, v=f'ñ {i}') for i in range(3000)] + [state('s', id=2999)]
    assert_same(*both(kafka_bootstrap, lines, tmp_path), messages=3000)


ODD = {
    'k': {'type': ['null', 'string', 'number', 'object', 'boolean']},
    'n': {'type': ['null', 'number']}, 'text': {'type': ['null', 'string']},
    'obj': {'type': ['null', 'object']}, 'list': {'type': ['null', 'array']},
}


def test_odd_values_and_keys(kafka_bootstrap, tmp_path):
    lines = [schema_line('s', ODD, key_properties=['k'])] + [
        record('s', k='a', n=1e16, text='it\'s "q" \\ \t\n 🚀 Zürich', obj={'z': 1, 'a': [1.5]},
               list=[1, 'x', None]),
        record('s', k=1.5, n=-0.0, text='', obj={}, list=[]),
        record('s', k={'nested': True}, n=0.1, text=None),
        record('s', k=True, n=123456789012345678901234567890),
        record('s', k=None, n=1e-7, extra='not in the schema'),
        record('s', k=7),
        record('s', k='Ω', n=5e-324),
    ]
    # One partition: messages without a key go to a random one.
    assert_same(*both(kafka_bootstrap, lines, tmp_path, partitions=1), messages=7)


def test_small_batches_and_streams_without_keys(kafka_bootstrap, tmp_path):
    lines = [schema_line('s', {'id': {'type': ['integer']}, 'pad': {'type': ['string']}})]
    lines += [line for i in range(500) for line in (
        [record('s', id=i, pad='x' * 100)] + ([state('s', id=i)] if i % 100 == 99 else []))]
    assert_same(*both(kafka_bootstrap, lines, tmp_path, partitions=1,
                      maximum_batch_size_mb=0.01), messages=500)


def test_a_record_that_fails_late_sends_nothing(kafka_bootstrap, tmp_path):
    """Record 5,000 of a batch fails validation: the Rust destination had sent the 4,999
    before it (a topic has no transaction to roll back); now it sends none."""
    lines = [schema_line('s', {'id': {'type': ['integer']}}, disable_column_type_check=False)]
    lines += [record('s', id=i) for i in range(4999)] + [record('s', id='not an integer')]
    # Another stream after it keeps the run, and its producer, going.
    lines += [schema_line('t', {'id': {'type': ['integer']}})]
    lines += [record('t', id=100000 + i) for i in range(10)]
    topic = new_topic(kafka_bootstrap)
    rust = write('rust', kafka_bootstrap, topic, lines, tmp_path)
    assert rust[0] != 0
    ids = sorted(value['id'] for messages in consumed(kafka_bootstrap, topic).values()
                 for _, _, value in messages)
    assert ids == list(range(100000, 100010))


def test_failures_fail_both(kafka_bootstrap, tmp_path):
    properties = {'id': {'type': ['integer']}}
    cases = {
        'record_before_schema': [record('s', id=1)],
        'unknown_type': [schema_line('s', properties), json.dumps(dict(type='WHAT'))],
        'validation': [schema_line('s', properties, disable_column_type_check=False),
                       record('s', id='not an integer')],
    }
    for name, lines in cases.items():
        topic = new_topic(kafka_bootstrap)
        python = write('python', kafka_bootstrap, topic, lines, tmp_path / name)
        rust = write('rust', kafka_bootstrap, topic, lines, tmp_path / name)
        assert python[0] != 0, f'{name}: Python wrote'
        assert rust[0] != 0, f'{name}: Rust wrote: {rust[2][-2000:]}'


def test_the_rust_destination_waits_for_a_broker_coming_up(kafka_bootstrap, tmp_path):
    """The broker is down when the batch starts and up 5 seconds later: the Rust
    destination delivers every message; the Python one fails at once."""
    if 'localhost' not in kafka_bootstrap and '127.0.0.1' not in kafka_bootstrap:
        pytest.skip('needs a broker it can stop: a local container')
    container = os.getenv('MAGE_TEST_KAFKA_CONTAINER', 'bench_kafka')
    if subprocess.run(['docker', 'inspect', container], capture_output=True).returncode:
        pytest.skip(f'no {container} container to stop')
    topic = new_topic(kafka_bootstrap)
    lines = [schema_line('s', {'id': {'type': ['integer']}}, key_properties=['id'])]
    lines += [record('s', id=i) for i in range(2000)]
    subprocess.run(['docker', 'stop', container], check=True, capture_output=True)

    def start_later():
        time.sleep(5)
        subprocess.run(['docker', 'start', container], check=True, capture_output=True)

    starter = threading.Thread(target=start_later)
    starter.start()
    try:
        rust = write('rust', kafka_bootstrap, topic, lines, tmp_path)
    finally:
        starter.join()
    assert rust[0] == 0, rust[2][-3000:]
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        found = consumed(kafka_bootstrap, topic)
        if sum(len(m) for m in found.values()) == 2000:
            break
    assert sorted(int(k) for m in found.values() for k, _, _ in m) == list(range(2000))

    subprocess.run(['docker', 'stop', container], check=True, capture_output=True)
    try:
        python = write('python', kafka_bootstrap, f'it_down_{uuid.uuid4().hex[:8]}', lines,
                       tmp_path / 'py')
    finally:
        subprocess.run(['docker', 'start', container], check=True, capture_output=True)
        time.sleep(10)
    assert python[0] != 0

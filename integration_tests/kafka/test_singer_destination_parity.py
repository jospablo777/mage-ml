"""
The Kafka Singer destination (`mage-service singer destination kafka`, ADR-0050) against
what MageML's Python program sent for the same lines (recorded in singer_expected/kafka.json
while it existed): every message compared by partition, order, key and value (their
`_mage_created_at` and `_mage_updated_at` aside, which hold the run's time), and the state.
Odd values and keys, small batches, failures; a broker that comes up after the destination
started.
"""
import json
import subprocess
import sys
import threading
import time
import uuid

from integration_tests.exported_services import stream_service_binary
from integration_tests.kafka.test_broker_restart import broker  # noqa: F401 (fixture)
from integration_tests.kafka.test_integrations import DESTINATION
from integration_tests.singer_expected import compact, expected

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


def sent(program, kafka_bootstrap, lines, tmp_path, partitions, **extra):
    """A program's state and the messages it sent, into a new topic."""
    topic = new_topic(kafka_bootstrap, partitions)
    code, state, output = write(program, kafka_bootstrap, topic, lines, tmp_path, **extra)
    assert code == 0, output[-3000:]
    return json.loads(json.dumps(dict(
        state=json.loads(state) if state else None,
        messages={str(p): dict(count=len(m), messages=compact(json.loads(json.dumps(
            m, default=str))))
            for p, m in consumed(kafka_bootstrap, topic).items()},
    ), default=str))


def check(key, kafka_bootstrap, lines, tmp_path, partitions=3, messages=None, **extra):
    """The engine's messages and state, as the Python program sent them for these lines."""
    want = expected('kafka', key, lambda: sent('python', kafka_bootstrap, lines, tmp_path,
                                               partitions, **extra))
    got = sent('rust', kafka_bootstrap, lines, tmp_path, partitions, **extra)
    assert got == want
    if messages is not None:
        assert sum(m['count'] for m in got['messages'].values()) == messages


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
    check('keyed_records', kafka_bootstrap, lines, tmp_path, messages=3000)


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
    check('odd_values_and_keys', kafka_bootstrap, lines, tmp_path, partitions=1, messages=7)


def test_small_batches_and_streams_without_keys(kafka_bootstrap, tmp_path):
    lines = [schema_line('s', {'id': {'type': ['integer']}, 'pad': {'type': ['string']}})]
    lines += [line for i in range(500) for line in (
        [record('s', id=i, pad='x' * 100)] + ([state('s', id=i)] if i % 100 == 99 else []))]
    check('small_batches', kafka_bootstrap, lines, tmp_path, partitions=1, messages=500,
          maximum_batch_size_mb=0.01)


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


def test_failures_fail(kafka_bootstrap, tmp_path):
    properties = {'id': {'type': ['integer']}}
    cases = {
        'record_before_schema': [record('s', id=1)],
        'validation': [schema_line('s', properties, disable_column_type_check=False),
                       record('s', id='not an integer')],
    }
    for name, lines in cases.items():
        topic = new_topic(kafka_bootstrap)
        rust = write('rust', kafka_bootstrap, topic, lines, tmp_path / name)
        assert rust[0] != 0, f'{name}: Rust wrote: {rust[2][-2000:]}'


def test_a_message_of_an_unknown_type_is_logged_and_skipped(kafka_bootstrap, tmp_path):
    """As singer-python reads a tap's output (4171c85e8): a newer message type does not fail
    the run; the records around it are written."""
    lines = [schema_line('s', {'id': {'type': ['integer']}}), record('s', id=1),
             json.dumps(dict(type='WHAT')), record('s', id=2)]
    topic = new_topic(kafka_bootstrap)
    code, _, output = write('rust', kafka_bootstrap, topic, lines, tmp_path)
    assert code == 0, output[-2000:]
    assert 'Unknown message type WHAT skipped' in output
    ids = sorted(value['id'] for messages in consumed(kafka_bootstrap, topic).values()
                 for _, _, value in messages)
    assert ids == [1, 2]


def test_the_rust_destination_waits_for_a_broker_coming_up(broker, tmp_path):  # noqa: F811
    """The broker is down when the batch starts and up 5 seconds later: the destination
    delivers every message (the Python one failed at once). The test runs its own broker
    (test_broker_restart's), so stopping it touches no other test."""
    container, kafka_bootstrap = broker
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

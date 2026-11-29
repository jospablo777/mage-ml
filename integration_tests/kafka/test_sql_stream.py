"""
A SQL block in an exported service: 1,000 orders read from Kafka, the query keeps those of
50 or more, doubles the amount and upper-cases the country, in the engine, without Python.
The stream is bounded (stop_at: end), so it finishes.
"""
import json
import textwrap
import uuid
from pathlib import Path

from kafka.admin import KafkaAdminClient, NewTopic

from integration_tests.exported_services import (
    RunningService,
    export_service,
    stream_service_binary,
)
from integration_tests.kafka.test_bounded_stream import finished_stream
from integration_tests.kafka.test_exactly_once import read_committed
from integration_tests.kafka.test_stream_conformance import wait_for

ORDERS = 1000
QUERY = '''
SELECT id, amount * 2 AS doubled, upper(country) AS country
FROM {{ df_1 }}
WHERE amount >= 50;
'''


def make_pipeline(project, topics, group, query=QUERY, event_time=False):
    from mage_ai.data_preparation.models.block import Block
    from mage_ai.data_preparation.models.constants import PipelineType
    from mage_ai.data_preparation.models.pipeline import Pipeline

    name = f'sql_{uuid.uuid4().hex[:8]}'
    pipeline = Pipeline.create(name, pipeline_type=PipelineType.STREAMING, repo_path=project)

    def add(suffix, kind, code, language, upstream=()):
        block = Block.create(f'{name}_{suffix}', kind, project, language=language)
        Path(block.file_path).write_text(textwrap.dedent(code))
        pipeline.add_block(block, upstream_block_uuids=[b.uuid for b in upstream])
        return block

    source = add('source', 'data_loader', f'''
        connector_type: kafka
        bootstrap_server: "{{{{ env_var('KAFKA_BOOTSTRAP') }}}}"
        topic: {topics[0]}
        consumer_group: {group}
        auto_offset_reset: earliest
        batch_size: 100
        timeout_ms: 200
        stop_at: end
    ''' + ('''
        event_time:
          field: at
          format: epoch_s
          lateness_seconds: 0
          on_late: pass
    ''' if event_time else ''), 'yaml')
    picked = add('pick', 'transformer', query, 'sql', [source])
    add('out', 'data_exporter', f'''
        connector_type: kafka
        bootstrap_server: "{{{{ env_var('KAFKA_BOOTSTRAP') }}}}"
        topic: {topics[1]}
    ''', 'yaml', [picked])
    return pipeline


def test_a_sql_block_filters_and_computes_each_batch_in_the_engine(
    kafka_bootstrap, mage_project, tmp_path,
):
    from kafka import KafkaProducer

    topics = [f'it_sql_in_{uuid.uuid4().hex[:8]}', f'it_sql_out_{uuid.uuid4().hex[:8]}']
    admin = KafkaAdminClient(bootstrap_servers=kafka_bootstrap)
    admin.create_topics([NewTopic(t, num_partitions=2, replication_factor=1) for t in topics])
    admin.close()
    pipeline = make_pipeline(mage_project, topics, f'g_{uuid.uuid4().hex[:8]}')
    service = None
    try:
        directory = export_service(mage_project, pipeline.uuid, tmp_path)
        manifest = json.loads((directory / 'service.json').read_text())
        [stream] = [p for p in manifest['pipelines'] if p.get('stream')]
        assert [b['language'] for b in stream['blocks']] == ['sql']

        producer = KafkaProducer(bootstrap_servers=kafka_bootstrap,
                                 value_serializer=lambda v: json.dumps(v).encode())
        for i in range(ORDERS):
            producer.send(topics[0], dict(id=i, amount=i % 100,
                                          country='cr' if i % 2 else 'us'))
        producer.flush()
        producer.close()

        service = RunningService(stream_service_binary(), directory, tmp_path / 'data',
                                 KAFKA_BOOTSTRAP=kafka_bootstrap)
        service.start()
        wait_for(lambda: finished_stream(service), timeout=180)
        service.stop()

        out = {m['id']: m for m in read_committed(kafka_bootstrap, topics[1])}
        assert sorted(out) == [i for i in range(ORDERS) if i % 100 >= 50]
        assert all(m['doubled'] == (i % 100) * 2 for i, m in out.items())
        assert {m['country'] for m in out.values()} == {'CR', 'US'}
        assert list(out[51]) == ['id', 'doubled', 'country'], 'fields in the query\'s order'
    except AssertionError:
        if service and service.log.is_file():
            print(service.log.read_text()[-6000:])
        raise
    finally:
        if service and service.process and service.process.poll() is None:
            service.stop()
        pipeline.delete()


WINDOWED = '''
SELECT card_id, count(*) AS payments, sum(amount) AS total
FROM {{ df_1 }}
GROUP BY card_id, TUMBLE(INTERVAL '100 seconds')
'''


def test_a_sql_query_grouped_by_a_window_runs_as_the_engines_window(
    kafka_bootstrap, mage_project, tmp_path,
):
    """1,000 orders over ten cards, an order a second: a window of 100 seconds per card
    closes when the watermark passes its end, so nine of each card's ten windows close."""
    from kafka import KafkaProducer

    topics = [f'it_sqlw_in_{uuid.uuid4().hex[:8]}', f'it_sqlw_out_{uuid.uuid4().hex[:8]}']
    admin = KafkaAdminClient(bootstrap_servers=kafka_bootstrap)
    admin.create_topics([NewTopic(t, num_partitions=1, replication_factor=1) for t in topics])
    admin.close()
    pipeline = make_pipeline(mage_project, topics, f'g_{uuid.uuid4().hex[:8]}',
                             query=WINDOWED, event_time=True)
    service = None
    try:
        directory = export_service(mage_project, pipeline.uuid, tmp_path)
        manifest = json.loads((directory / 'service.json').read_text())
        [stream] = [p for p in manifest['pipelines'] if p.get('stream')]
        assert [b['language'] for b in stream['blocks']] == ['window']

        producer = KafkaProducer(bootstrap_servers=kafka_bootstrap,
                                 value_serializer=lambda v: json.dumps(v).encode())
        for i in range(ORDERS):
            producer.send(topics[0], dict(card_id=f'c{i % 10}', amount=i, at=i))
        producer.flush()
        producer.close()

        service = RunningService(stream_service_binary(), directory, tmp_path / 'data',
                                 KAFKA_BOOTSTRAP=kafka_bootstrap)
        service.start()
        wait_for(lambda: finished_stream(service), timeout=180)
        service.stop()

        windows = read_committed(kafka_bootstrap, topics[1])
        assert len(windows) == 90, windows[:3]
        first = [w for w in windows if w['card_id'] == 'c3'][0]
        assert first['window_start'] == '1970-01-01T00:00:00.000Z'
        assert (first['payments'], first['total']) == (10, sum(range(3, 100, 10)))
        assert set(first) == {'card_id', 'window_start', 'window_end', 'payments', 'total'}
    except AssertionError:
        if service and service.log.is_file():
            print(service.log.read_text()[-6000:])
        raise
    finally:
        if service and service.process and service.process.poll() is None:
            service.stop()
        pipeline.delete()


MATCHED = '''
SELECT * FROM {{ df_1 }} MATCH_RECOGNIZE (
  PARTITION BY card_id
  ORDER BY at
  MEASURES FIRST(S.at) AS first_small_at, SUM(S.amount) AS small_total,
           COUNT(S.*) AS smalls, L.amount AS large_amount, MATCH_ROWTIME() AS matched_at
  ONE ROW PER MATCH
  AFTER MATCH SKIP PAST LAST ROW
  PATTERN (S{3} L) WITHIN INTERVAL '10' MINUTE
  DEFINE S AS amount < 1, L AS amount > 500
)
'''


def test_a_match_recognize_query_runs_as_the_engines_pattern(
    kafka_bootstrap, mage_project, tmp_path,
):
    """200 payments over ten cards, one a second: each card pays three small amounts then a
    large one, five times over, so each card matches five times, each match once."""
    from kafka import KafkaProducer

    topics = [f'it_sqlp_in_{uuid.uuid4().hex[:8]}', f'it_sqlp_out_{uuid.uuid4().hex[:8]}']
    admin = KafkaAdminClient(bootstrap_servers=kafka_bootstrap)
    admin.create_topics([NewTopic(t, num_partitions=1, replication_factor=1) for t in topics])
    admin.close()
    pipeline = make_pipeline(mage_project, topics, f'g_{uuid.uuid4().hex[:8]}',
                             query=MATCHED, event_time=True)
    service = None
    try:
        directory = export_service(mage_project, pipeline.uuid, tmp_path)
        manifest = json.loads((directory / 'service.json').read_text())
        [stream] = [p for p in manifest['pipelines'] if p.get('stream')]
        assert [b['language'] for b in stream['blocks']] == ['pattern']

        producer = KafkaProducer(bootstrap_servers=kafka_bootstrap,
                                 value_serializer=lambda v: json.dumps(v).encode())
        for i in range(200):
            large = (i // 10) % 4 == 3
            producer.send(topics[0], dict(card_id=f'c{i % 10}', at=i,
                                          amount=900 if large else 0.5))
        producer.flush()
        producer.close()

        service = RunningService(stream_service_binary(), directory, tmp_path / 'data',
                                 KAFKA_BOOTSTRAP=kafka_bootstrap)
        service.start()
        wait_for(lambda: finished_stream(service), timeout=180)
        service.stop()

        matches = read_committed(kafka_bootstrap, topics[1])
        assert len(matches) == 50, matches[:3]
        c3 = [m for m in matches if m['card_id'] == 'c3']
        assert len(c3) == 5
        assert c3[0] == dict(card_id='c3', first_small_at=3, small_total=1.5, smalls=3,
                             large_amount=900, matched_at='1970-01-01T00:00:33.000Z')
        assert [m['first_small_at'] for m in c3] == [3, 43, 83, 123, 163]
    except AssertionError:
        if service and service.log.is_file():
            print(service.log.read_text()[-6000:])
        raise
    finally:
        if service and service.process and service.process.poll() is None:
            service.stop()
        pipeline.delete()


GREEDY = MATCHED.replace('PATTERN (S{3} L)', 'PATTERN (S+ L)')


def test_one_or_more_takes_each_rounds_small_payments(kafka_bootstrap, mage_project, tmp_path):
    """Ten cards, five rounds each: a round is one to three small payments then a large one.
    PATTERN (S+ L) gives one match per round with that round's small payments, all of them."""
    from kafka import KafkaProducer

    topics = [f'it_sqlg_in_{uuid.uuid4().hex[:8]}', f'it_sqlg_out_{uuid.uuid4().hex[:8]}']
    admin = KafkaAdminClient(bootstrap_servers=kafka_bootstrap)
    admin.create_topics([NewTopic(t, num_partitions=1, replication_factor=1) for t in topics])
    admin.close()
    pipeline = make_pipeline(mage_project, topics, f'g_{uuid.uuid4().hex[:8]}',
                             query=GREEDY, event_time=True)
    payments, expected, at = [], {}, 0
    for round_ in range(5):
        for card in range(10):
            smalls = (round_ + card) % 3 + 1
            expected.setdefault(f'c{card}', []).append((at, smalls))
            for _ in range(smalls):
                payments.append(dict(card_id=f'c{card}', at=at, amount=0.5))
                at += 1
            payments.append(dict(card_id=f'c{card}', at=at, amount=900))
            at += 1
    service = None
    try:
        directory = export_service(mage_project, pipeline.uuid, tmp_path)
        manifest = json.loads((directory / 'service.json').read_text())
        [stream] = [p for p in manifest['pipelines'] if p.get('stream')]
        assert stream['blocks'][0]['pattern']['steps'][0]['more'] is True

        producer = KafkaProducer(bootstrap_servers=kafka_bootstrap,
                                 value_serializer=lambda v: json.dumps(v).encode())
        for payment in payments:
            producer.send(topics[0], payment)
        producer.flush()
        producer.close()

        service = RunningService(stream_service_binary(), directory, tmp_path / 'data',
                                 KAFKA_BOOTSTRAP=kafka_bootstrap)
        service.start()
        wait_for(lambda: finished_stream(service), timeout=180)
        service.stop()

        matches = read_committed(kafka_bootstrap, topics[1])
        assert len(matches) == 50, matches[:3]
        for card, rounds in expected.items():
            got = [(m['first_small_at'], m['smalls']) for m in matches if m['card_id'] == card]
            assert got == rounds, (card, got)
        assert all(m['small_total'] == m['smalls'] * 0.5 for m in matches)
    except AssertionError:
        if service and service.log.is_file():
            print(service.log.read_text()[-6000:])
        raise
    finally:
        if service and service.process and service.process.poll() is None:
            service.stop()
        pipeline.delete()


def test_any_number_matches_rounds_without_small_payments_too(
    kafka_bootstrap, mage_project, tmp_path,
):
    """PATTERN (S* L): each large payment is a match with the small ones before it in its
    round, none included: zero smalls give a count of 0, no first time and a sum of 0."""
    from kafka import KafkaProducer

    topics = [f'it_sqlo_in_{uuid.uuid4().hex[:8]}', f'it_sqlo_out_{uuid.uuid4().hex[:8]}']
    admin = KafkaAdminClient(bootstrap_servers=kafka_bootstrap)
    admin.create_topics([NewTopic(t, num_partitions=1, replication_factor=1) for t in topics])
    admin.close()
    pipeline = make_pipeline(mage_project, topics, f'g_{uuid.uuid4().hex[:8]}',
                             query=MATCHED.replace('PATTERN (S{3} L)', 'PATTERN (S* L)'),
                             event_time=True)
    payments, expected, at = [], {}, 0
    for round_ in range(4):
        for card in range(5):
            smalls = (round_ + card) % 3
            first = at if smalls else None
            for _ in range(smalls):
                payments.append(dict(card_id=f'c{card}', at=at, amount=0.5))
                at += 1
            payments.append(dict(card_id=f'c{card}', at=at, amount=900))
            expected.setdefault(f'c{card}', []).append((first, smalls, smalls * 0.5))
            at += 1
    service = None
    try:
        directory = export_service(mage_project, pipeline.uuid, tmp_path)
        producer = KafkaProducer(bootstrap_servers=kafka_bootstrap,
                                 value_serializer=lambda v: json.dumps(v).encode())
        for payment in payments:
            producer.send(topics[0], payment)
        producer.flush()
        producer.close()

        service = RunningService(stream_service_binary(), directory, tmp_path / 'data',
                                 KAFKA_BOOTSTRAP=kafka_bootstrap)
        service.start()
        wait_for(lambda: finished_stream(service), timeout=180)
        service.stop()

        matches = read_committed(kafka_bootstrap, topics[1])
        assert len(matches) == 20, matches[:3]
        for card, rounds in expected.items():
            got = [(m['first_small_at'], m['smalls'], m['small_total'])
                   for m in matches if m['card_id'] == card]
            assert got == rounds, (card, got)
    except AssertionError:
        if service and service.log.is_file():
            print(service.log.read_text()[-6000:])
        raise
    finally:
        if service and service.process and service.process.poll() is None:
            service.stop()
        pipeline.delete()

from unittest.mock import patch

from mage_ai.streaming.sinks.kinesis import KinesisSink
from mage_ai.tests.base_test import TestCase


class KinesisTests(TestCase):
    def test_init(self):
        with patch.object(KinesisSink, 'init_client') as mock_init_client:
            KinesisSink(dict(
                connector_type='kinesis',
                stream_name='test_stream',
                partition_key='test_key',
            ))
            mock_init_client.assert_called_once()

    def test_init_invalid_config(self):
        with patch.object(KinesisSink, 'init_client') as mock_init_client:
            with self.assertRaises(Exception) as context:
                KinesisSink(dict(
                    connector_type='kinesis',
                    stream_name='test_stream',
                ))
            self.assertTrue(
                '__init__() missing 1 required positional argument: \'partition_key\''
                in str(context.exception),
            )
            self.assertEqual(mock_init_client.call_count, 0)


class FakeKinesis:
    """put_records as Kinesis answers it: more than 500 records refused, and the first
    `throttled` records of each call refused once each."""

    def __init__(self, throttled=0):
        self.calls = []
        self.throttled = throttled
        self.refused = set()
        self.stored = []

    def put_records(self, Records, StreamName):
        if len(Records) > 500:
            raise Exception('ValidationException: Records must have length <= 500')
        self.calls.append(len(Records))
        results, failed = [], 0
        for index, record in enumerate(Records):
            if index < self.throttled and record['Data'] not in self.refused:
                self.refused.add(record['Data'])
                results.append(dict(ErrorCode='ProvisionedThroughputExceededException',
                                    ErrorMessage='slow down'))
                failed += 1
            else:
                self.stored.append(record['Data'])
                results.append(dict(SequenceNumber='1', ShardId='shardId-0'))
        return dict(FailedRecordCount=failed, Records=results)


class KinesisBatchTests(TestCase):
    def sink(self, client):
        with patch.object(KinesisSink, 'init_client'):
            sink = KinesisSink(dict(connector_type='kinesis', stream_name='s',
                                    partition_key='k'))
        sink.kinesis_client = client
        return sink

    def test_a_batch_past_500_records_goes_in_calls_of_500(self):
        # I-681: one call for the whole batch, which Kinesis refuses past 500 records.
        client = FakeKinesis()
        self.sink(client).batch_write([dict(id=i) for i in range(1201)])
        self.assertEqual(client.calls, [500, 500, 201])
        self.assertEqual(len(client.stored), 1201)

    def test_refused_records_are_sent_again(self):
        # I-681: records a call refused (FailedRecordCount) were dropped.
        client = FakeKinesis(throttled=3)
        with patch('mage_ai.streaming.sinks.kinesis.time.sleep'):
            self.sink(client).batch_write([dict(id=i) for i in range(10)])
        self.assertEqual(sorted(client.stored), sorted(
            f'{{"id": {i}}}'.encode() for i in range(10)))
        self.assertEqual(client.calls, [10, 3])

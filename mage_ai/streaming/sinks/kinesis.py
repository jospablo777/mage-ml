import json
import time
from dataclasses import dataclass
from typing import Dict, List

import boto3

from mage_ai.shared.config import BaseConfig
from mage_ai.streaming.sinks.base import BaseSink

# Kinesis' limits for one PutRecords call.
MAX_RECORDS = 500
MAX_CALL_BYTES = 5 * 1024 * 1024
RESEND_SECONDS = 120


@dataclass
class KinesisConfig(BaseConfig):
    stream_name: str        # Kinesis stream name
    partition_key: str      # The partition key to use for the data.


class KinesisSink(BaseSink):
    config_class = KinesisConfig

    def init_client(self):
        self.kinesis_client = boto3.client('kinesis')

    def test_connection(self):
        return True

    def write(self, message: Dict):
        self._print(f'Ingest data {message}, time={time.time()}')
        self.kinesis_client.put_record(
            StreamName=self.config.stream_name,
            Data=json.dumps(message),
            PartitionKey=self.config.partition_key,
        )

    def batch_write(self, messages: List[Dict]):
        """
        PutRecords in calls of at most 500 records and 5 MiB, Kinesis' limits; records a call
        refuses (a throttled shard) are sent again with backoff. One call for the batch
        failed past 500 records, and refused records were dropped (I-681).
        """
        if not messages:
            return
        self._print(
            f'Batch ingest {len(messages)} records, time={time.time()}. Sample: {messages[0]}')
        records = [
            {
                'Data': json.dumps(d).encode('utf-8'),
                'PartitionKey': self.config.partition_key,
            } for d in messages
        ]
        call, size = [], 0
        for record in records:
            record_size = len(record['Data']) + len(record['PartitionKey'])
            if call and (len(call) == MAX_RECORDS or size + record_size > MAX_CALL_BYTES):
                self.__put(call)
                call, size = [], 0
            call.append(record)
            size += record_size
        if call:
            self.__put(call)

    def __put(self, records: List[Dict]):
        wait = 0.1
        deadline = time.monotonic() + RESEND_SECONDS
        while True:
            response = self.kinesis_client.put_records(
                Records=records,
                StreamName=self.config.stream_name,
            )
            if not response.get('FailedRecordCount'):
                return
            refused = [
                record for record, result in zip(records, response['Records'])
                if result.get('ErrorCode')
            ]
            if time.monotonic() + wait > deadline:
                first = next(r for r in response['Records'] if r.get('ErrorCode'))
                raise Exception(
                    f'Kinesis refused {len(refused)} records for {RESEND_SECONDS} s; the last: '
                    f'{first.get("ErrorCode")} {first.get("ErrorMessage")}'
                )
            time.sleep(wait)
            wait = min(wait * 2, 2)
            records = refused

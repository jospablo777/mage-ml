import argparse
import os
import sys
from datetime import datetime, timezone
from io import BytesIO
from typing import Dict, List

from google.cloud.storage import Client

from mage_integrations.destinations import exact_numbers
from mage_integrations.destinations.base import Destination
from mage_integrations.destinations.utils import update_record_with_internal_columns
from mage_integrations.utils.frames import (
    batch_file_name,
    frame_from_records,
    nested_values_as_json,
    parquet_frame,
)


class GoogleCloudStorage(Destination):
    @property
    def bucket(self) -> str:
        return self.config['bucket']

    @property
    def file_type(self) -> str:
        return self.config.get('file_type')

    @property
    def object_key_path(self) -> str:
        return self.config.get('object_key_path', '')

    def build_client(self) -> Client:
        credential_file = self.config.get('google_application_credentials')
        if credential_file:
            return Client.from_service_account_json(
                json_credentials_path=credential_file,
            )
        return Client()

    @property
    def exact_numbers(self) -> bool:
        return self.config.get('exact_numbers') is not False

    def exact_columns(self, stream: str, properties: Dict, prefix: str) -> Dict:
        """How the stream's exact columns are written in this run, decided at its first batch."""
        decided = self.__dict__.setdefault('_exact_columns', {})
        if stream not in decided:
            decided[stream] = exact_numbers.decide_forms(
                properties, self.exact_numbers, self.file_type, prefix,
                lambda: self.newest_parquet_types(prefix), self.logger,
            )
        return decided[stream]

    def newest_parquet_types(self, prefix: str):
        """The column types of the newest Parquet file under prefix; None without one."""
        client = self.build_client()
        newest = None
        for blob in client.list_blobs(self.bucket, prefix=prefix.rstrip('/') + '/'):
            if blob.name.endswith('.parquet') and (newest is None or blob.updated > newest.updated):
                newest = blob
        if newest is None:
            return None

        def read_range(start: int, end: int) -> bytes:
            # download_as_bytes' end is the last byte read.
            return newest.download_as_bytes(start=start, end=end - 1)

        return exact_numbers.footer_types(newest.size, read_range)

    def export_batch_data(self, record_data: List[Dict], stream: str, tags: Dict = None) -> None:
        client = self.build_client()

        table_name = self.config.get('table')

        tags = dict(
            records=len(record_data),
            stream=stream,
            table_name=table_name,
        )

        self.logger.info('Export data started', tags=tags)

        # Add _mage_created_at and _mage_updated_at columns
        for r in record_data:
            r['record'] = update_record_with_internal_columns(r['record'])

        records = [d['record'] for d in record_data]
        properties = (self.schemas or {}).get(stream, {}).get('properties')
        df = frame_from_records(records, properties)
        object_key = os.path.join(self.object_key_path, table_name)
        decimals = exact_numbers.exact_frame(
            df, records, self.exact_columns(stream, properties, object_key), self.file_type,
        )

        buffer = BytesIO()
        if self.file_type == 'parquet':
            # Microseconds keep what pandas stores; milliseconds dropped them.
            exact_numbers.write_parquet(
                parquet_frame(df),
                buffer,
                decimals,
                coerce_timestamps='us',
                allow_truncated_timestamps=True,
            )
        elif self.file_type == 'csv':
            nested_values_as_json(df).to_csv(buffer, index=False)
        else:
            raise Exception(f'File type {self.file_type} is not supported.')

        buffer.seek(0)

        curr_time = datetime.now(timezone.utc)

        filename = batch_file_name(curr_time, self.file_type)

        date_partition_format = self.config.get('date_partition_format')
        if date_partition_format:
            object_key = os.path.join(object_key, curr_time.strftime(date_partition_format))

        object_key = os.path.join(object_key, filename)

        bucket = client.bucket(self.bucket)
        blob = bucket.blob(object_key)
        blob.upload_from_file(buffer)

        tags.update(
            records_inserted=len(record_data),
        )

        self.logger.info('Export data completed.', tags=tags)

    def test_connection(self) -> None:
        client = self.build_client()
        client.get_bucket(self.bucket)


if __name__ == '__main__':
    destination = GoogleCloudStorage(
        argument_parser=argparse.ArgumentParser(),
        batch_processing=True,
    )
    destination.process(sys.stdin.buffer)

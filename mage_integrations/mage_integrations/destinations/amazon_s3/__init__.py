import argparse
import os
import sys
from datetime import datetime, timezone
from io import BytesIO
from typing import Dict, List

import boto3
import pandas as pd
from botocore.config import Config

from mage_integrations.destinations import exact_numbers
from mage_integrations.destinations.base import Destination
from mage_integrations.destinations.constants import COLUMN_FORMAT_DATETIME
from mage_integrations.destinations.utils import update_record_with_internal_columns
from mage_integrations.utils.frames import (
    batch_file_name,
    frame_from_records,
    nested_values_as_json,
    parquet_frame,
)


def datetime_column(column: pd.Series, name: str) -> pd.Series:
    """
    A date-time column's ISO 8601 text as timestamps: in UTC when its values carry an offset,
    naive when none does. Values with different offsets (local times across a daylight
    saving change), or naive ones with aware ones, failed the batch; one offset gave each
    batch's file its own time zone; and text that is not ISO 8601 was guessed by dateutil
    (01/02/2026 as January or February), and a number was read as nanoseconds since 1970.
    I-689.
    """
    for value in column:
        if not (value is None or isinstance(value, str) or value is pd.NA
                or (isinstance(value, float) and value != value)):
            raise ValueError(f'Column {name}: {value!r} is not ISO 8601 text.')
    try:
        try:
            parsed = pd.to_datetime(column, format='ISO8601')
        except ValueError as error:
            if 'Mixed timezones' not in str(error):
                raise
            parsed = pd.to_datetime(column, format='ISO8601', utc=True)
    except ValueError as error:
        raise ValueError(f'Column {name}: {error}') from error
    if parsed.dt.tz is not None:
        parsed = parsed.dt.tz_convert('UTC')
    return parsed


class AmazonS3(Destination):
    @property
    def bucket(self) -> str:
        return self.config['bucket']

    @property
    def file_type(self) -> str:
        return self.config.get('file_type')

    @property
    def object_key_path(self) -> str:
        return self.config['object_key_path']

    @property
    def region(self) -> str:
        return self.config.get('aws_region', 'us-west-2')

    @property
    def endpoint(self) -> str:
        return self.config.get("aws_endpoint")

    def build_client(self):
        config = Config(
           retries={
              'max_attempts': 10,
              'mode': 'standard',
           },
        )

        if (
            not self.config.get('aws_access_key_id') and
            not self.config.get('aws_secret_access_key') and
            self.config.get('role_arn')
        ):
            # Assume IAM role and get credentials
            role_session_name = self.config.get('role_session_name', 'mage-data-integration')
            sts_session = boto3.Session()
            sts_connection = sts_session.client('sts')
            assume_role_object = sts_connection.assume_role(
                RoleArn=self.config.get('role_arn'),
                RoleSessionName=role_session_name,
            )

            session = boto3.Session(
                aws_access_key_id=assume_role_object['Credentials']['AccessKeyId'],
                aws_secret_access_key=assume_role_object['Credentials']['SecretAccessKey'],
                aws_session_token=assume_role_object['Credentials']['SessionToken'],
            )

            return session.client(
                's3',
                config=config,
                region_name=self.region,
            )

        return boto3.client(
            's3',
            aws_access_key_id=self.config.get('aws_access_key_id'),
            aws_secret_access_key=self.config.get('aws_secret_access_key'),
            config=config,
            region_name=self.region,
            endpoint_url=self.endpoint,
        )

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
        pages = client.get_paginator('list_objects_v2').paginate(
            Bucket=self.bucket, Prefix=prefix.rstrip('/') + '/',
        )
        for page in pages:
            for item in page.get('Contents', []):
                if item['Key'].endswith('.parquet') and (
                        newest is None or item['LastModified'] > newest['LastModified']):
                    newest = item
        if newest is None:
            return None

        def read_range(start: int, end: int) -> bytes:
            return client.get_object(
                Bucket=self.bucket, Key=newest['Key'], Range=f'bytes={start}-{end - 1}',
            )['Body'].read()

        return exact_numbers.footer_types(newest['Size'], read_range)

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

        # Convert data types
        schema = self.schemas[stream]
        for column, column_settings in schema['properties'].items():
            if COLUMN_FORMAT_DATETIME == column_settings.get('format') and column in df:
                df[column] = datetime_column(df[column], column)

        column_header_format = self.config.get('column_header_format')
        if column_header_format:
            column_mapping = None
            if column_header_format == 'lower':
                column_mapping = {col: col.lower() for col in df.columns}
            elif column_header_format == 'upper':
                column_mapping = {col: col.upper() for col in df.columns}
            if column_mapping:
                df = df.rename(columns=column_mapping)
                decimals = {column_mapping.get(k, k): v for k, v in decimals.items()}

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

        client.put_object(Body=buffer, Bucket=self.bucket, Key=object_key)

        tags.update(
            records_inserted=len(record_data),
        )

        self.logger.info('Export data completed.', tags=tags)

    def test_connection(self) -> None:
        client = self.build_client()
        client.head_bucket(Bucket=self.bucket)


if __name__ == '__main__':
    destination = AmazonS3(
        argument_parser=argparse.ArgumentParser(),
        batch_processing=True,
    )
    destination.process(sys.stdin.buffer)

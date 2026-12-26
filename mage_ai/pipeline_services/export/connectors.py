"""
Stream connectors: each source's and sink's settings as the engine takes them, checked and
with secrets as environment references.
"""
import base64
import importlib
import os
import re
import sys
from pathlib import Path
from typing import Dict, List, Optional, Set

from mage_ai.pipeline_services.secrets import secret_variable_name

from .base import Capture, _literal
from .settings import (
    SECRET_SETTINGS,
    _cloud_secret_marks,
    _io_config_parts,
    _variable_mark,
    compile_io_config,
)

# Stream connectors services run, by Mage's connector_type: the manifest kind.
STREAM_SOURCES = {
    'kafka': 'kafka', 'webhook': 'http', 'rabbitmq': 'rabbitmq', 'ibm_mq': 'ibm_mq',
    # Amplitude's Webhooks destination: one event per request, retried for hours, with the
    # event's uuid in the body.
    'amplitude': 'http',
    # Read through Event Hubs' Kafka endpoint.
    'azure_event_hub': 'kafka',
    # nats is Mage's name (the block templates, the executor); nats_js an older alias.
    'nats': 'nats', 'nats_js': 'nats', 'mongodb': 'mongodb',
    # Changes by logical replication.
    'postgres': 'postgres',
    # Changes from the binary log (ADR-0048).
    'mysql': 'mysql',
    'amazon_sqs': 'sqs', 'google_cloud_pubsub': 'pubsub', 'activemq': 'activemq',
    # New files in S3, GCS, Azure or a folder, each read once.
    'object_storage': 'object_storage',
    # Shards read with positions saved after the sinks.
    'kinesis': 'kinesis',
    # Points of each time window, the window saved after the sinks.
    'influxdb': 'influxdb',
}
STREAM_SINKS = {
    'kafka': 'kafka', 'dummy': 'stdout', 'http': 'http', 'feast': 'feast', 'rabbitmq': 'rabbitmq',
    'ibm_mq': 'ibm_mq', 'object_storage': 'object_storage', 'amazon_s3': 'object_storage',
    'google_cloud_storage': 'object_storage', 'postgres': 'postgres',
    'clickhouse': 'clickhouse', 'nats': 'nats', 'nats_js': 'nats', 'mongodb': 'mongodb',
    'google_cloud_pubsub': 'pubsub', 'activemq': 'activemq',
    'elasticsearch': 'search', 'opensearch': 'search', 'influxdb': 'influxdb',
    # Amplitude's Batch Event Upload API: rows as events or user properties.
    'amplitude': 'amplitude',
    'iceberg': 'iceberg',
    'delta': 'delta',
    # MageML's MySQL sink (mage_ai.io.mysql's export): an io_config.yaml profile.
    'mysql': 'mysql',
    # MageML's SQL Server sink (mage_ai.io.mssql's export): the engine's SQL Server
    # destination writer, bulk load without an ODBC driver.
    'mssql': 'mssql',
    # A Delta table on Azure Data Lake Storage, written by the engine's Delta sink.
    'azure_data_lake': 'delta',
    'kinesis': 'kinesis',
}


# What the ClickHouse sink takes from the export config of MageML's sink, besides its
# io_config.yaml profile.
CLICKHOUSE_EXPORT_SETTINGS = {
    'table_name', 'database', 'auto_clean_name', 'case_sensitive', 'allow_reserved_words',
}
# MageML's PostgreSQL stream sink settings, and TLS.
POSTGRES_SINK_SETTINGS = {
    'host', 'port', 'database', 'username', 'password', 'schema', 'table',
    'unique_constraints', 'unique_conflict_method', 'auto_clean_name', 'case_sensitive',
    'allow_reserved_words', 'sslmode', 'sslrootcert', 'connect_timeout', 'history', 'mirror',
    'rescued_data_column',
}
# MageML's PostgreSQL change capture source, and the root certificate services also take.
POSTGRES_SOURCE_SETTINGS = {
    'host', 'port', 'database', 'user', 'password', 'replication_slot', 'publication_name',
    'tables', 'create_slot', 'batch_size', 'batch_timeout', 'start_lsn', 'connect_timeout',
    'sslmode', 'sslrootcert', 'snapshot',
}
MYSQL_SOURCE_SETTINGS = {
    'host', 'port', 'database', 'user', 'username', 'password', 'tables', 'server_id',
    'snapshot', 'sslmode', 'sslrootcert', 'connect_timeout', 'batch_size', 'batch_timeout',
}
# Object storage sinks: the generic one, and Mage's S3 and GCS sinks, which name a bucket.
OBJECT_STORAGE_SETTINGS = {
    'url', 'format', 'date_partition_format', 'endpoint_url', 'region', 'buffer_size_mb',
    'buffer_timeout_seconds',
}
# The file source: which files, how to read them, and how often to look.
FILE_SOURCE_SETTINGS = {
    'url', 'format', 'pattern', 'delimiter', 'header', 'infer_types', 'start', 'poll_seconds',
    'settle_seconds', 'file_column', 'endpoint_url', 'region', 'delivery',
}
FILE_SOURCE_FORMATS = ('auto', 'csv', 'jsonl', 'json', 'ndjson', 'parquet')
MAGE_OBJECT_SINK_SETTINGS = {
    'bucket', 'prefix', 'file_type', 'buffer_size_mb', 'buffer_timeout_seconds',
    'date_partition_format', 'path_to_credentials_json_file',
}
IBM_MQ_SETTINGS = {
    'queue_manager', 'channel', 'connection_name', 'host', 'port', 'queue', 'user', 'password',
    'application_name', 'cipher_spec', 'key_repository', 'certificate_label',
}
IBM_MQ_SOURCE_SETTINGS = IBM_MQ_SETTINGS | {'connections', 'batch_size', 'batch_timeout'}
# IBM's redistributable MQ client for exported images: Linux x86-64 only (IBM publishes no
# arm64 one). Pinned and checked.
IBM_MQ_CLIENT_VERSION = '9.4.5.1'
IBM_MQ_CLIENT_SHA256 = 'd01fa65721639040755ab155291d1f6327bd429e4f503748abe0f3b3a04fa853'
IBM_MQ_CLIENT_URL = (
    'https://public.dhe.ibm.com/ibmdl/export/pub/software/websphere/messaging/mqdev/redist/'
    f'{IBM_MQ_CLIENT_VERSION}-IBM-MQC-Redist-LinuxX64.tar.gz'
)
# Mage's RabbitMQ settings the engine's connector reads.
RABBITMQ_SETTINGS = {
    'connection_host', 'connection_port', 'queue_name', 'username', 'password',
    'amqp_url_virtual_host', 'url_protocol',
}
RABBITMQ_SOURCE_SETTINGS = RABBITMQ_SETTINGS | {
    'prefetch_count', 'batch_size', 'batch_timeout', 'configure_consume', 'consume_config',
}
RABBITMQ_SINK_SETTINGS = RABBITMQ_SETTINGS | {'exchange', 'routing_key'}
FEAST_SINK_SETTINGS = {
    'url', 'push_source_name', 'to', 'headers', 'timeout_seconds', 'allow_private',
}
HTTP_SINK_SETTINGS = {'url', 'headers', 'timeout_seconds', 'format', 'allow_private'}
AMPLITUDE_SINK_SETTINGS = {
    'api_key', 'region', 'url', 'event_type', 'user_properties', 'columns', 'key_columns',
    'min_id_length', 'timeout_seconds', 'allow_private',
}
AMPLITUDE_COLUMN_FIELDS = {'user_id', 'device_id', 'time', 'insert_id'}
# Header names whose values are credentials: written as env_var() references.
CREDENTIAL_HEADER = re.compile(r'auth|token|key|secret|password|cookie', re.IGNORECASE)
# What comes next, for the message that names an unsupported connector.
STREAM_PLANNED = 'Pulsar comes next'
# A webhook source's settings: requests signed with an HMAC of the body, and how long a
# caller waits and a retry's key is remembered.
WEBHOOK_SETTINGS = {
    'signature', 'answer_within_seconds', 'dedupe_window_seconds',
    # The message field that identifies a request without an Idempotency-Key header.
    'idempotency_key_field',
}
SIGNATURE_SETTINGS = {'header', 'prefix', 'secret'}
# Mage's Kafka settings the engine's connector reads; others stop the export, as Mage's own
# settings class refuses unknown keys.
KAFKA_SETTINGS = {
    'bootstrap_server', 'bootstrap_servers', 'security_protocol', 'sasl_config', 'ssl_config',
    'api_version', 'librdkafka',
    # IBM Event Streams' service credentials JSON, which stands for the brokers and sign-in.
    'event_streams_credentials',
}
KAFKA_SOURCE_SETTINGS = KAFKA_SETTINGS | {
    'topic', 'topics', 'consumer_group', 'auto_offset_reset', 'batch_size', 'timeout_ms',
    'include_metadata', 'serde_config', 'offset', 'max_partition_fetch_bytes',
    # at_least_once (the default) or exactly_once: in Kafka or PostgreSQL transactions.
    'delivery',
    # A bounded stream: end, or a time in milliseconds; the stream ends once read to it.
    'stop_at',
}
KAFKA_SINK_SETTINGS = KAFKA_SETTINGS | {
    'topic', 'batch_size', 'timeout_ms',
    # The message's field whose value keys the Kafka message, and whether a message shaped
    # {"data": ..., "metadata": ...} is taken apart (true, the default) or written as it is.
    'key', 'envelope',
}
# OAUTHBEARER: the engine signs in with an OAuth client credentials grant, as MageML does.
SASL_SETTINGS = {'mechanism', 'username', 'password', 'oauth_token_url', 'oauth_client_id',
                 'oauth_client_secret', 'oauth_scope'}
SSL_SETTINGS = {'cafile', 'certfile', 'keyfile', 'password', 'check_hostname'}


def compile_stream_config(text: str, variables: Dict) -> Dict:
    """
    A stream block's YAML settings with env_var() and mage_secret_var() kept as references
    the engine fills in at run time. variables() reads the pipeline's variables, as Mage does.
    Raises ValueError for templates a service can't fill in.
    """
    import jinja2
    import yaml

    def unsupported(name):
        def function(*args, **kwargs):
            raise ValueError(
                f'it uses {name}(), which services can\'t fill in for stream connectors; read '
                'the value with env_var() and set it in the service\'s environment.'
            )
        return function

    environment = jinja2.Environment(undefined=jinja2.StrictUndefined)
    try:
        rendered = environment.from_string(text).render(
            env_var=_variable_mark,
            mage_secret_var=lambda name: _variable_mark(secret_variable_name(name)),
            **_cloud_secret_marks(),
            variables=lambda name: (variables or {}).get(name),
            json_value=unsupported('json_value'),
        )
    except jinja2.TemplateError as error:
        raise ValueError(f'it has a template services can\'t fill in: {error}')
    try:
        config = yaml.safe_load(rendered)
    except yaml.YAMLError as error:
        raise ValueError(f'its YAML is not valid: {error}')
    if not isinstance(config, dict):
        raise ValueError('its settings are not a YAML mapping.')
    return _io_config_parts(config)


def _kafka_settings(config: Dict, allowed: Set[str], where: str,
                    problems: List[str]) -> Dict:
    unknown = sorted(set(config) - allowed)
    if unknown:
        problems.append(f'{where}: unknown Kafka settings {", ".join(unknown)}.')
    for section, keys in (('sasl_config', SASL_SETTINGS), ('ssl_config', SSL_SETTINGS)):
        value = config.get(section)
        if value is None:
            continue
        if not isinstance(value, dict):
            problems.append(f'{where}: {section} must be a mapping.')
            continue
        extra = sorted(set(value) - keys)
        if extra:
            problems.append(
                f'{where}: {section} settings {", ".join(extra)} are not supported by services '
                'yet.'
            )
    if _literal(config.get('event_streams_credentials')):
        problems.append(
            f"{where}: event_streams_credentials is written in the file; use "
            f"\"{{{{ env_var('NAME') }}}}\" and set NAME to the service credentials JSON in the "
            "service's environment."
        )
    for section, key in SECRET_SETTINGS:
        if _literal((config.get(section) or {}).get(key)):
            problems.append(
                f"{where}: {section}.{key} is written in the file; use "
                f"\"{{{{ env_var('NAME') }}}}\" and set NAME in the service's environment."
            )
    settings = {k: v for k, v in config.items() if k not in ('batch_size', 'timeout_ms')}
    if 'max_partition_fetch_bytes' in settings:
        extra = dict(settings.get('librdkafka') or {})
        extra['max.partition.fetch.bytes'] = settings.pop('max_partition_fetch_bytes')
        settings['librdkafka'] = extra
    # librdkafka finds the broker's protocol version itself.
    settings.pop('api_version', None)
    return settings


def _webhook_settings(config: Dict, where: str, problems: List[str]) -> Dict:
    unknown = sorted(set(config) - WEBHOOK_SETTINGS)
    if unknown:
        problems.append(f'{where}: unknown webhook settings {", ".join(unknown)}.')
    signature = config.get('signature')
    if signature is not None:
        if not isinstance(signature, dict):
            problems.append(f'{where}: signature must be a mapping (header, prefix, secret).')
        else:
            extra = sorted(set(signature) - SIGNATURE_SETTINGS)
            if extra:
                problems.append(f'{where}: unknown signature settings {", ".join(extra)}.')
            secret = signature.get('secret')
            if not secret:
                problems.append(f'{where}: signature needs a secret.')
            elif _literal(secret):
                problems.append(
                    f"{where}: signature.secret is written in the file; use "
                    f"\"{{{{ env_var('NAME') }}}}\" and set NAME in the service's environment."
                )
    for key in ('answer_within_seconds', 'dedupe_window_seconds'):
        value = config.get(key)
        if value is not None and not (isinstance(value, int) and value > 0):
            problems.append(f'{where}: {key} must be a whole number of seconds above 0.')
    field = config.get('idempotency_key_field')
    if field is not None and not (isinstance(field, str) and field.strip()):
        problems.append(f'{where}: idempotency_key_field must name a field of the messages.')
    return {k: v for k, v in config.items() if k in WEBHOOK_SETTINGS}


def _http_sink_settings(config: Dict, where: str, problems: List[str]) -> Dict:
    unknown = sorted(set(config) - HTTP_SINK_SETTINGS)
    if unknown:
        problems.append(f'{where}: unknown HTTP sink settings {", ".join(unknown)}.')
    url = config.get('url')
    if not url:
        problems.append(f'{where}: an HTTP sink needs a url.')
    elif isinstance(url, str) and not url.startswith(('https://', 'http://')):
        problems.append(f'{where}: the url must start with https:// or http://.')
    headers = config.get('headers') or {}
    if not isinstance(headers, dict):
        problems.append(f'{where}: headers must be a mapping of names to values.')
        headers = {}
    for name, value in headers.items():
        if CREDENTIAL_HEADER.search(str(name)) and _literal(value):
            problems.append(
                f"{where}: the {name} header is written in the file; use "
                f"\"{{{{ env_var('NAME') }}}}\" and set NAME in the service's environment."
            )
    if config.get('format') not in (None, 'json', 'ndjson'):
        problems.append(f"{where}: format is json (an array per batch) or ndjson.")
    return {k: v for k, v in config.items() if k in HTTP_SINK_SETTINGS}


def _amplitude_sink_settings(config: Dict, where: str, problems: List[str]) -> Dict:
    unknown = sorted(set(config) - AMPLITUDE_SINK_SETTINGS)
    if unknown:
        problems.append(f'{where}: unknown Amplitude sink settings {", ".join(unknown)}.')
    if not config.get('api_key'):
        problems.append(f"{where}: an Amplitude sink needs api_key, the project's API key.")
    elif _literal(config.get('api_key')):
        problems.append(
            f"{where}: api_key is written in the file; use "
            f"\"{{{{ env_var('AMPLITUDE_API_KEY') }}}}\" and set it in the service's "
            'environment.'
        )
    region = config.get('region') or 'US'
    if isinstance(region, str) and region.upper() not in ('US', 'EU'):
        problems.append(f'{where}: region is US or EU.')
    columns = config.get('columns') or {}
    if not isinstance(columns, dict) or set(columns) - AMPLITUDE_COLUMN_FIELDS:
        problems.append(
            f'{where}: columns maps user_id, device_id, time or insert_id to a column, such '
            'as {user_id: customer_id, time: created_at}.'
        )
    if not isinstance(config.get('key_columns') or [], list):
        problems.append(f'{where}: key_columns is a list of columns.')
    if isinstance(config.get('region'), str):
        config = dict(config, region=config['region'].upper())
    return {k: v for k, v in config.items() if k in AMPLITUDE_SINK_SETTINGS}


def _rabbitmq_connector(block, role: str, config: Dict, where: str,
                        problems: List[str]) -> Dict:
    allowed = RABBITMQ_SOURCE_SETTINGS if role == 'source' else RABBITMQ_SINK_SETTINGS
    unknown = sorted(set(config) - allowed)
    if unknown:
        problems.append(f'{where}: unknown RabbitMQ settings {", ".join(unknown)}.')
    if not config.get('connection_host'):
        problems.append(f'{where}: RabbitMQ settings need connection_host.')
    if role == 'source' and not config.get('queue_name'):
        problems.append(f'{where}: a RabbitMQ source needs queue_name.')
    if _literal(config.get('password')) and config.get('password') != 'guest':
        problems.append(
            f"{where}: password is written in the file; use "
            f"\"{{{{ env_var('NAME') }}}}\" and set NAME in the service's environment."
        )
    if (config.get('consume_config') or {}).get('auto_ack'):
        problems.append(
            f'{where}: consume_config.auto_ack acknowledges messages as they arrive, before '
            'any sink took them; services acknowledge after the sinks, so remove it.'
        )
    settings = {k: v for k, v in config.items() if k in RABBITMQ_SETTINGS
                or k in ('prefetch_count', 'exchange', 'routing_key')}
    connector = dict(name=block.uuid, kind='rabbitmq', config=settings)
    if role == 'source':
        # Mage's RabbitMQ source batches by count and seconds.
        if config.get('batch_size'):
            connector['batch_size'] = config['batch_size']
        if config.get('batch_timeout'):
            connector['timeout_ms'] = int(float(config['batch_timeout']) * 1000)
    return connector


NATS_SETTINGS = {'server_url', 'subject', 'stream_name', 'nkeys_seed_str', 'user_credentials',
                 'use_tls', 'ssl_config'}
NATS_SOURCE_SETTINGS = NATS_SETTINGS | {'consumer_name', 'batch_size', 'timeout', 'ack_wait',
                                        'consumer_type', 'use_queue_group'}
NATS_SINK_SETTINGS = NATS_SETTINGS | {'timeout'}


def _nats_connector(block, role: str, config: Dict, where: str, problems: List[str]) -> Dict:
    """MageML's NATS JetStream source (a durable pull consumer) and sink."""
    allowed = NATS_SOURCE_SETTINGS if role == 'source' else NATS_SINK_SETTINGS
    unknown = sorted(set(config) - allowed)
    if unknown:
        problems.append(f'{where}: unknown NATS settings {", ".join(unknown)}.')
    for key in ('server_url', 'subject') + (('stream_name',) if role == 'source' else ()):
        if not config.get(key):
            problems.append(f'{where}: NATS settings need {key}.')
    credentials = config.get('user_credentials')
    secrets = [config.get('nkeys_seed_str')]
    if isinstance(credentials, (list, tuple)) and len(credentials) == 2:
        secrets.append(credentials[1])
    if any(_literal(secret) for secret in secrets):
        problems.append(
            f"{where}: a NATS password or seed is written in the file; use "
            f"\"{{{{ env_var('NAME') }}}}\" and set NAME in the service's environment."
        )
    if role == 'source' and str(config.get('consumer_type') or 'PULL').upper() != 'PULL':
        problems.append(
            f'{where}: services read NATS with a pull consumer; remove consumer_type: PUSH '
            '(the same durable consumer cannot be both).'
        )
    settings = {k: v for k, v in config.items() if k in NATS_SETTINGS
                or (role == 'source' and k in ('consumer_name', 'ack_wait'))}
    connector = dict(name=block.uuid, kind='nats', config=settings)
    if role == 'source':
        if config.get('batch_size'):
            connector['batch_size'] = config['batch_size']
        if config.get('timeout'):
            connector['timeout_ms'] = int(float(config['timeout']) * 1000)
    return connector


MONGODB_SOURCE_SETTINGS = {'connection_str', 'database', 'collection', 'batch_size', 'pipeline',
                           'operation_time', 'start_after', 'full_document',
                           'checkpoint_collection'}
MONGODB_SINK_SETTINGS = {'connection_string', 'database_name', 'collection_name',
                         'unique_constraints'}


def _mongodb_connector(block, role: str, config: Dict, where: str,
                       problems: List[str]) -> Dict:
    """MageML's MongoDB change stream source and collection sink."""
    allowed = MONGODB_SOURCE_SETTINGS if role == 'source' else MONGODB_SINK_SETTINGS
    unknown = sorted(set(config) - allowed)
    if unknown:
        problems.append(f'{where}: unknown MongoDB settings {", ".join(unknown)}.')
    url_key = 'connection_str' if role == 'source' else 'connection_string'
    required = (url_key, 'database') if role == 'source' else (
        url_key, 'database_name', 'collection_name')
    for key in required:
        if not config.get(key):
            problems.append(f'{where}: MongoDB settings need {key}.')
    url = config.get(url_key)
    if _literal(url) and isinstance(url, str) and re.search(r'://[^/@]+:[^/@]*@', url):
        problems.append(
            f"{where}: {url_key} holds a password written in the file; use "
            f"\"{{{{ env_var('NAME') }}}}\" and set NAME in the service's environment."
        )
    settings = {k: v for k, v in config.items() if k in allowed and k != 'batch_size'}
    connector = dict(name=block.uuid, kind='mongodb', config=settings)
    if role == 'source' and config.get('batch_size'):
        connector['batch_size'] = config['batch_size']
    return connector


def _ibm_mq_connector(block, role: str, config: Dict, where: str,
                      problems: List[str]) -> Dict:
    allowed = IBM_MQ_SOURCE_SETTINGS if role == 'source' else IBM_MQ_SETTINGS
    unknown = sorted(set(config) - allowed)
    if unknown:
        problems.append(f'{where}: unknown IBM MQ settings {", ".join(unknown)}.')
    if not config.get('channel'):
        problems.append(f'{where}: IBM MQ settings need channel.')
    if not config.get('queue'):
        problems.append(f'{where}: IBM MQ settings need queue.')
    if not (config.get('connection_name') or config.get('host')):
        problems.append(f'{where}: IBM MQ settings need connection_name (host(port)) or host.')
    if bool(config.get('cipher_spec')) != bool(config.get('key_repository')):
        problems.append(f'{where}: IBM MQ TLS needs both cipher_spec and key_repository.')
    if _literal(config.get('password')):
        problems.append(
            f"{where}: password is written in the file; use "
            f"\"{{{{ env_var('NAME') }}}}\" and set NAME in the service's environment."
        )
    settings = {k: v for k, v in config.items()
                if k in IBM_MQ_SETTINGS or k == 'connections'}
    connector = dict(name=block.uuid, kind='ibm_mq', config=settings)
    if role == 'source':
        if config.get('batch_size'):
            connector['batch_size'] = config['batch_size']
        if config.get('batch_timeout'):
            connector['timeout_ms'] = int(float(config['batch_timeout']) * 1000)
    return connector


def _file_source_connector(block, config: Dict, where: str, problems: List[str]) -> Dict:
    """
    New files under a url, each read once: the engine keeps the files it found and the row it
    read up to in the pipeline's state, or, under exactly_once, in the table it writes.
    """
    unknown = sorted(set(config) - FILE_SOURCE_SETTINGS)
    if unknown:
        problems.append(f'{where}: unknown file source settings {", ".join(unknown)}.')
    if not config.get('url'):
        problems.append(
            f'{where}: the file source needs url, such as s3://bucket/landing or '
            'file:///data/landing.'
        )
    file_format = str(config.get('format') or 'auto').lower()
    if file_format not in FILE_SOURCE_FORMATS:
        problems.append(
            f'{where}: format {file_format} is not read; use csv, jsonl, parquet or auto (by '
            "each file's extension)."
        )
    start = str(config.get('start') or 'earliest').lower()
    if start not in ('earliest', 'latest'):
        problems.append(
            f'{where}: start is earliest (the files there now, then new ones) or latest (only '
            'files that arrive later).'
        )
    for key in ('poll_seconds', 'settle_seconds'):
        if key in config:
            try:
                if float(config[key]) < 0:
                    raise ValueError
            except (TypeError, ValueError):
                problems.append(f'{where}: {key} is a number of seconds.')
    delimiter = config.get('delimiter')
    if delimiter is not None and str(delimiter) not in ('tab', '\\t') \
            and len(str(delimiter)) != 1:
        problems.append(f'{where}: delimiter is one character, such as , or ; or tab.')
    settings = {k: config[k] for k in sorted(FILE_SOURCE_SETTINGS) if k in config}
    for key in ('poll_seconds', 'settle_seconds'):
        if key in settings:
            try:
                settings[key] = float(settings[key])
            except (TypeError, ValueError):
                pass
    return dict(name=block.uuid, kind='object_storage', config=settings)


def _object_storage_connector(block, connector_type: str, config: Dict, where: str,
                              problems: List[str]) -> Dict:
    """
    One object per batch: the generic sink names a url; Mage's amazon_s3 and
    google_cloud_storage sinks a bucket and prefix. Their buffer settings become the stream's
    batch size and wait, so objects hold what Mage's buffers held, and a batch is
    acknowledged only once its object is written.
    """
    if connector_type == 'object_storage':
        allowed = OBJECT_STORAGE_SETTINGS
    else:
        allowed = MAGE_OBJECT_SINK_SETTINGS
    unknown = sorted(set(config) - allowed)
    if unknown:
        problems.append(f'{where}: unknown object storage settings {", ".join(unknown)}.')
    settings = {}
    if connector_type == 'object_storage':
        if not config.get('url'):
            problems.append(f'{where}: object storage needs url, such as s3://bucket/prefix.')
        settings.update({k: config[k] for k in ('url', 'format', 'date_partition_format',
                                                 'endpoint_url', 'region') if config.get(k)})
    else:
        if not config.get('bucket'):
            problems.append(f'{where}: {connector_type} needs bucket.')
        scheme = 's3' if connector_type == 'amazon_s3' else 'gs'
        prefix = str(config.get('prefix') or '').strip('/')
        settings['url'] = f'{scheme}://{config.get("bucket")}' + (f'/{prefix}' if prefix else '')
        file_type = str(config.get('file_type') or 'parquet').lower()
        if file_type in ('json', 'jsonl'):
            settings['format'] = 'jsonl'
        elif file_type == 'parquet':
            settings['format'] = 'parquet'
        else:
            problems.append(
                f'{where}: file_type {file_type} would change values (CSV has no types); '
                'services write parquet or json.'
            )
        if config.get('date_partition_format'):
            settings['date_partition_format'] = config['date_partition_format']
        if config.get('path_to_credentials_json_file'):
            problems.append(
                f'{where}: path_to_credentials_json_file names a file on this machine; set '
                "GOOGLE_APPLICATION_CREDENTIALS (or use the platform's identity) in the "
                "service's environment instead."
            )
    if str(settings.get('format', 'parquet')) not in ('parquet', 'jsonl'):
        problems.append(f'{where}: format is parquet or jsonl.')
    connector = dict(name=block.uuid, kind='object_storage', config=settings)
    if config.get('buffer_size_mb'):
        connector['buffer_bytes'] = int(float(config['buffer_size_mb']) * 1024 * 1024)
    if config.get('buffer_timeout_seconds'):
        connector['buffer_ms'] = int(float(config['buffer_timeout_seconds']) * 1000)
    return connector


def _postgres_sink_settings(config: Dict, where: str, problems: List[str]) -> Dict:
    unknown = sorted(set(config) - POSTGRES_SINK_SETTINGS)
    if unknown:
        problems.append(f'{where}: unknown PostgreSQL settings {", ".join(unknown)}.')
    for key in ('host', 'database', 'username', 'table'):
        if not config.get(key):
            problems.append(f'{where}: PostgreSQL settings need {key}.')
    if _literal(config.get('password')):
        problems.append(
            f"{where}: password is written in the file; use "
            f"\"{{{{ env_var('NAME') }}}}\" and set NAME in the service's environment."
        )
    method = str(config.get('unique_conflict_method') or 'IGNORE').upper()
    if method not in ('IGNORE', 'UPDATE'):
        problems.append(f'{where}: unique_conflict_method is IGNORE or UPDATE.')
    history = config.get('history')
    if history is not None:
        key = history.get('key') if isinstance(history, dict) else None
        keys = [key] if isinstance(key, str) else key
        if not isinstance(keys, list) or not keys or not all(
            isinstance(k, str) and k for k in keys
        ):
            problems.append(
                f'{where}: history is {{key: [id], time: _mage_commit_time}}, the columns of a '
                "row's key and the field its version starts at."
            )
        if config.get('unique_constraints'):
            problems.append(f'{where}: history keeps every version of a key; it takes no '
                            'unique_constraints.')
    mirror = config.get('mirror')
    if mirror is not None:
        key = mirror.get('key') if isinstance(mirror, dict) else None

        def columns(value) -> bool:
            value = [value] if isinstance(value, str) else value
            return isinstance(value, list) and bool(value) and all(
                isinstance(c, str) and c for c in value
            )

        if not (columns(key) or (isinstance(key, dict) and key and all(
            columns(v) for v in key.values()
        ))):
            problems.append(
                f'{where}: mirror is {{key: [id], deletes: delete}}, or key by table: '
                '{orders: [order_id]}.'
            )
        if isinstance(mirror, dict) and mirror.get('deletes', 'delete') not in ('delete', 'soft'):
            problems.append(f'{where}: mirror deletes is delete or soft.')
        if history is not None or config.get('unique_constraints'):
            problems.append(f'{where}: mirror upserts by its own key; it takes no history or '
                            'unique_constraints.')
    return {k: v for k, v in config.items() if k in POSTGRES_SINK_SETTINGS}


SQS_SOURCE_SETTINGS = {
    'queue_name', 'queue_url', 'batch_size', 'wait_time_seconds', 'serde_config',
    'message_deletion_method', 'receivers', 'visibility_timeout', 'region', 'endpoint_url',
}


def _sqs_connector(block, config: Dict, where: str, problems: List[str]) -> Dict:
    """MageML's Amazon SQS source; services delete each message after the sinks."""
    unknown = sorted(set(config) - SQS_SOURCE_SETTINGS)
    if unknown:
        problems.append(f'{where}: unknown SQS settings {", ".join(unknown)}.')
    if not (config.get('queue_name') or config.get('queue_url')):
        problems.append(f'{where}: SQS settings need queue_name or queue_url.')
    if str(config.get('message_deletion_method') or '').upper() == 'MANUAL':
        problems.append(
            f'{where}: message_deletion_method MANUAL hands blocks the messages to delete; a '
            'service deletes each message once every sink took it. Remove the setting.'
        )
    method = str((config.get('serde_config') or {}).get('serialization_method') or 'JSON')
    if method.upper() not in ('JSON', 'RAW_VALUE'):
        problems.append(f'{where}: SQS messages are JSON or RAW_VALUE, not {method}.')
    settings = {k: v for k, v in config.items()
                if k in SQS_SOURCE_SETTINGS
                and k not in ('batch_size', 'message_deletion_method')}
    connector = dict(name=block.uuid, kind='sqs', config=settings)
    if config.get('batch_size'):
        connector['batch_size'] = config['batch_size']
    return connector


KINESIS_SINK_SETTINGS = {'stream_name', 'partition_key', 'region', 'endpoint_url'}
KINESIS_SOURCE_SETTINGS = {'stream_name', 'batch_size', 'region', 'endpoint_url'}


def _kinesis_source_connector(block, config: Dict, where: str, problems: List[str]) -> Dict:
    """
    MageML's Kinesis source: the stream's shards, each shard's last sequence the sinks took
    saved in the service's state; batch_size is the records a GetRecords call takes.
    """
    unknown = sorted(set(config) - KINESIS_SOURCE_SETTINGS)
    if unknown:
        problems.append(f'{where}: unknown Kinesis source settings {", ".join(unknown)}.')
    if not config.get('stream_name'):
        problems.append(f'{where}: the Kinesis source needs stream_name.')
    settings = {k: v for k, v in config.items() if k in KINESIS_SOURCE_SETTINGS}
    return dict(name=block.uuid, kind='kinesis', config=settings)


def _kinesis_sink_connector(block, config: Dict, where: str, problems: List[str]) -> Dict:
    """
    MageML's Kinesis sink: the stream and the partition key every record gets. Credentials,
    region and endpoint come from the service's environment as boto3 reads them
    (AWS_ACCESS_KEY_ID, AWS_REGION, AWS_ENDPOINT_URL_KINESIS).
    """
    unknown = sorted(set(config) - KINESIS_SINK_SETTINGS)
    if unknown:
        problems.append(f'{where}: unknown Kinesis sink settings {", ".join(unknown)}.')
    for key in ('stream_name', 'partition_key'):
        if not config.get(key):
            problems.append(f'{where}: the Kinesis sink needs {key}.')
    settings = {k: v for k, v in config.items() if k in KINESIS_SINK_SETTINGS}
    return dict(name=block.uuid, kind='kinesis', config=settings)


PUBSUB_SETTINGS = {'project_id', 'topic_id', 'pubsub_emulator_host'}
PUBSUB_SOURCE_SETTINGS = PUBSUB_SETTINGS | {
    'subscription_id', 'batch_size', 'timeout', 'receivers', 'ack_deadline',
}


ACTIVEMQ_SETTINGS = {'connection_host', 'connection_port', 'queue_name', 'username',
                     'password'}
ACTIVEMQ_SOURCE_SETTINGS = ACTIVEMQ_SETTINGS | {
    'configure_consume', 'batch_size', 'batch_timeout', 'prefetch',
}


SEARCH_SETTINGS = {
    'elasticsearch': {'host', 'index_name', 'verify_certs', 'api_key', 'ca_cert', '_id',
                      '_op_type', '_source'},
    'opensearch': {'host', 'index_name', 'verify_certs', 'http_auth', 'ca_cert', '_id',
                   '_op_type', '_source', 'region', 'aws_service'},
}


def _search_connector(block, connector_type: str, config: Dict, where: str,
                      problems: List[str]) -> Dict:
    """MageML's Elasticsearch and OpenSearch sinks, through the bulk API."""
    allowed = SEARCH_SETTINGS[connector_type]
    label = 'OpenSearch' if connector_type == 'opensearch' else 'Elasticsearch'
    unknown = sorted(set(config) - allowed)
    if unknown:
        problems.append(f'{where}: unknown {label} settings {", ".join(unknown)}.')
    for key in ('host', 'index_name'):
        if not config.get(key):
            problems.append(f'{where}: {label} settings need {key}.')
    if _literal(config.get('api_key')):
        problems.append(
            f"{where}: api_key is written in the file; use \"{{{{ env_var('NAME') }}}}\" and "
            "set NAME in the service's environment."
        )
    auth = config.get('http_auth')
    if _literal(auth) and isinstance(auth, str) and auth != '@awsauth':
        problems.append(
            f"{where}: http_auth holds a password written in the file; use "
            f"\"{{{{ env_var('NAME') }}}}\" and set NAME in the service's environment."
        )
    ca_cert = config.get('ca_cert')
    if _literal(ca_cert) and isinstance(ca_cert, str) and '-----BEGIN' not in ca_cert:
        problems.append(
            f'{where}: ca_cert names a file on this machine; pass the PEM through an '
            "environment variable (\"{{{{ env_var('NAME') }}}}\") instead."
        )
    if str(config.get('_op_type') or 'index') not in ('index', 'create', 'update'):
        problems.append(f'{where}: _op_type is index, create or update.')
    settings = {k: v for k, v in config.items() if k in allowed}
    settings['engine'] = connector_type
    return dict(name=block.uuid, kind='search', config=settings)


INFLUXDB_SETTINGS = {'url', 'token', 'org', 'bucket', 'measurement', 'batch_size', 'timeout_ms'}


ICEBERG_SETTINGS = {'catalog', 'table', 'create_table', 'columns', 'partition_by',
                    'expire_snapshots', 'rescued_data_column', 'schema_evolution',
                    'timestamp_unit'}
# Iceberg catalog properties and Delta storage options that hold credentials.
TABLE_SECRETS = re.compile(r'token|credential|secret|password|key', re.IGNORECASE)


def _iceberg_connector(block, config: Dict, where: str, problems: List[str]) -> Dict:
    """MageML's Iceberg sink, through a REST catalog (ADR-0042)."""
    unknown = sorted(set(config) - ICEBERG_SETTINGS)
    if unknown:
        problems.append(f'{where}: unknown Iceberg settings {", ".join(unknown)}.')
    catalog = config.get('catalog')
    if not isinstance(catalog, dict) or not catalog.get('uri'):
        problems.append(f"{where}: Iceberg settings need catalog.uri, the REST catalog's URL.")
        catalog = catalog if isinstance(catalog, dict) else {}
    kind = str(catalog.get('type') or 'rest')
    if kind != 'rest':
        problems.append(
            f'{where}: Iceberg catalog type {kind}: services use REST catalogs (rest); a '
            'memory catalog lives in one process.'
        )
    for key, value in catalog.items():
        if TABLE_SECRETS.search(key) and _literal(value):
            problems.append(
                f"{where}: catalog.{key} is written in the file; use "
                f"\"{{{{ env_var('NAME') }}}}\" and set NAME in the service's environment."
            )
    table = str(config.get('table') or '')
    if len([p for p in table.split('.') if p]) < 2:
        problems.append(
            f'{where}: Iceberg settings need table with its namespace, such as analytics.events.'
        )
    from mage_ai.streaming.sinks.iceberg import (
        expire_settings,
        partition_field,
        rejoined,
    )

    partition_by = config.get('partition_by')
    if partition_by is not None:
        items = [partition_by] if isinstance(partition_by, str) else partition_by
        if not isinstance(items, list):
            problems.append(f'{where}: Iceberg partition_by is a list, such as [day(ts)].')
        else:
            for text in rejoined(items):
                try:
                    partition_field(text)
                except ValueError as error:
                    problems.append(f'{where}: {error}')
    try:
        expire_settings(config.get('expire_snapshots'))
    except ValueError as error:
        problems.append(f'{where}: {error}')
    _timestamp_unit(config, 'Iceberg', where, problems)
    settings = {k: v for k, v in config.items() if k in ICEBERG_SETTINGS}
    return dict(name=block.uuid, kind='iceberg', config=settings)


DELTA_SETTINGS = {'table', 'storage_options', 'create_table', 'columns', 'partition_by',
                  'rescued_data_column', 'schema_evolution', 'timestamp_unit'}


def resolved(value):
    """A value read from the environment ({'$parts': ...}), as the text it is when run."""
    return 'text' if isinstance(value, dict) and '$parts' in value else value


def _delta_connector(block, config: Dict, where: str, problems: List[str]) -> Dict:
    """MageML's Delta Lake sink: a table on object storage, or a folder."""
    from mage_ai.streaming.sinks.delta import check_settings

    unknown = sorted(set(config) - DELTA_SETTINGS)
    if unknown:
        problems.append(f'{where}: unknown Delta settings {", ".join(unknown)}.')
    options = config.get('storage_options')
    try:
        check_settings({
            **config,
            'table': resolved(config.get('table')),
            'storage_options': (
                {k: resolved(v) for k, v in options.items()} if isinstance(options, dict)
                else options
            ),
        })
    except ValueError as error:
        problems.append(f'{where}: {error}')
    for key, value in (options.items() if isinstance(options, dict) else []):
        if TABLE_SECRETS.search(key) and _literal(value):
            problems.append(
                f"{where}: storage_options.{key} is written in the file; use "
                f"\"{{{{ env_var('NAME') }}}}\" and set NAME in the service's environment."
            )
    settings = {k: v for k, v in config.items() if k in DELTA_SETTINGS}
    return dict(name=block.uuid, kind='delta', config=settings)


AZURE_DATA_LAKE_SETTINGS = {'table_uri', 'account_name', 'access_key', 'mode', 'file_type',
                            'timestamp_unit'}


def _azure_data_lake_connector(block, config: Dict, where: str, problems: List[str]) -> Dict:
    """
    MageML's Azure Data Lake sink appends each batch to a Delta table (deltalake's
    write_deltalake, which makes the table when it is missing): the engine's Delta sink with
    the account's name and key as delta-rs' Azure storage options.
    """
    unknown = sorted(set(config) - AZURE_DATA_LAKE_SETTINGS)
    if unknown:
        problems.append(f'{where}: unknown Azure Data Lake settings {", ".join(unknown)}.')
    if str(config.get('mode') or 'append').lower() != 'append':
        problems.append(f'{where}: a stream appends to its Delta table; mode is append.')
    if str(config.get('file_type') or 'delta').lower() != 'delta':
        problems.append(f'{where}: file_type {config.get("file_type")}: the sink writes Delta.')
    for key in ('table_uri', 'account_name', 'access_key'):
        if not config.get(key):
            problems.append(f'{where}: the Azure Data Lake sink needs {key}.')
    if _literal(config.get('access_key')):
        problems.append(
            f"{where}: access_key is written in the file; use "
            f"\"{{{{ env_var('NAME') }}}}\" and set NAME in the service's environment."
        )
    return dict(name=block.uuid, kind='delta', config=dict(
        table=config.get('table_uri'),
        storage_options=dict(
            azure_storage_account_name=config.get('account_name'),
            azure_storage_access_key=config.get('access_key'),
        ),
        create_table=True,
        **_timestamp_unit(config, 'Azure Data Lake', where, problems),
    ))


def _timestamp_unit(config: Dict, sink: str, where: str, problems: List[str]) -> Dict:
    """The sink's `timestamp_unit`, checked; empty when it has none."""
    from mage_ai.streaming.sinks.table_rows import check_timestamp_unit

    unit = config.get('timestamp_unit')
    if unit is None:
        return {}
    try:
        check_timestamp_unit(unit, sink)
    except ValueError as error:
        problems.append(f'{where}: {error}')
    return dict(timestamp_unit=unit)


def _influxdb_connector(block, config: Dict, where: str, problems: List[str]) -> Dict:
    """MageML's InfluxDB sink, as line protocol; batch_size and timeout_ms are not used."""
    unknown = sorted(set(config) - INFLUXDB_SETTINGS)
    if unknown:
        problems.append(f'{where}: unknown InfluxDB settings {", ".join(unknown)}.')
    for key in ('url', 'token', 'org'):
        if not config.get(key):
            problems.append(f'{where}: InfluxDB settings need {key}.')
    if _literal(config.get('token')):
        problems.append(
            f"{where}: token is written in the file; use \"{{{{ env_var('NAME') }}}}\" and "
            "set NAME in the service's environment."
        )
    settings = {
        k: v for k, v in config.items()
        if k in INFLUXDB_SETTINGS and k not in ('batch_size', 'timeout_ms')
    }
    return dict(name=block.uuid, kind='influxdb', config=settings)


INFLUXDB_SOURCE_SETTINGS = {
    'url', 'token', 'org', 'bucket', 'measurement', 'batch_size', 'timeout_ms', 'time_delay',
    'print_intervals', 'filter_fn',
}


def _influxdb_source_connector(block, config: Dict, where: str, problems: List[str]) -> Dict:
    """
    MageML's InfluxDB source: the points of each time window (timeout_ms long, moved back by
    time_delay), the window saved after the sinks. measurement and print_intervals do
    nothing, as in MageML; batch_size is the stream's.
    """
    unknown = sorted(set(config) - INFLUXDB_SOURCE_SETTINGS)
    if unknown:
        problems.append(f'{where}: unknown InfluxDB source settings {", ".join(unknown)}.')
    for key in ('url', 'token', 'org'):
        if not config.get(key):
            problems.append(f'{where}: InfluxDB source settings need {key}.')
    if _literal(config.get('token')):
        problems.append(
            f"{where}: token is written in the file; use \"{{{{ env_var('NAME') }}}}\" and "
            "set NAME in the service's environment."
        )
    settings = {
        k: v for k, v in config.items()
        if k in INFLUXDB_SOURCE_SETTINGS
        and k not in ('measurement', 'print_intervals', 'batch_size')
    }
    connector = dict(name=block.uuid, kind='influxdb', config=settings)
    if config.get('batch_size'):
        connector['batch_size'] = config['batch_size']
    return connector


def _activemq_connector(block, role: str, config: Dict, where: str,
                        problems: List[str]) -> Dict:
    """MageML's ActiveMQ source and sink, over STOMP."""
    allowed = ACTIVEMQ_SOURCE_SETTINGS if role == 'source' else ACTIVEMQ_SETTINGS | {
        'receipt_timeout'}
    unknown = sorted(set(config) - allowed)
    if unknown:
        problems.append(f'{where}: unknown ActiveMQ settings {", ".join(unknown)}.')
    for key in ('connection_host', 'connection_port', 'queue_name'):
        if not config.get(key):
            problems.append(f'{where}: ActiveMQ settings need {key}.')
    if _literal(config.get('password')):
        problems.append(
            f"{where}: password is written in the file; use "
            f"\"{{{{ env_var('NAME') }}}}\" and set NAME in the service's environment."
        )
    settings = {k: v for k, v in config.items()
                if k in allowed and k not in ('batch_size', 'batch_timeout', 'configure_consume')}
    connector = dict(name=block.uuid, kind='activemq', config=settings)
    if role == 'source':
        if config.get('batch_size'):
            connector['batch_size'] = config['batch_size']
        if config.get('batch_timeout'):
            connector['timeout_ms'] = int(float(config['batch_timeout']) * 1000)
    return connector


def _pubsub_connector(block, role: str, config: Dict, where: str,
                      problems: List[str]) -> Dict:
    """MageML's Google Cloud Pub/Sub source and sink."""
    allowed = PUBSUB_SOURCE_SETTINGS if role == 'source' else PUBSUB_SETTINGS
    if config.get('path_to_credentials_json_file'):
        problems.append(
            f'{where}: path_to_credentials_json_file names a file on this machine; set '
            "GOOGLE_APPLICATION_CREDENTIALS (or use the platform's identity) in the "
            "service's environment instead."
        )
    unknown = sorted(set(config) - allowed - {'path_to_credentials_json_file'})
    if unknown:
        problems.append(f'{where}: unknown Pub/Sub settings {", ".join(unknown)}.')
    required = ('project_id', 'topic_id', 'subscription_id') if role == 'source' else (
        'project_id', 'topic_id')
    for key in required:
        if not config.get(key):
            problems.append(f'{where}: Pub/Sub settings need {key}.')
    # timeout is MageML's wait of a streaming pull; services pull without end.
    settings = {k: v for k, v in config.items()
                if k in allowed and k not in ('batch_size', 'timeout')}
    connector = dict(name=block.uuid, kind='pubsub', config=settings)
    if role == 'source' and config.get('batch_size'):
        connector['batch_size'] = config['batch_size']
    return connector


def _postgres_source_connector(block, config: Dict, where: str, problems: List[str]) -> Dict:
    """MageML's change capture source: the slot and the publication, and its batches."""
    unknown = sorted(set(config) - POSTGRES_SOURCE_SETTINGS)
    if unknown:
        problems.append(f'{where}: unknown PostgreSQL source settings {", ".join(unknown)}.')
    if config.get('snapshot') not in (None, 'initial', 'never'):
        problems.append(f'{where}: PostgreSQL snapshot is initial or never.')
    for key in ('host', 'database', 'user'):
        if not config.get(key):
            problems.append(f'{where}: PostgreSQL source settings need {key}.')
    if _literal(config.get('password')):
        problems.append(
            f"{where}: password is written in the file; use "
            f"\"{{{{ env_var('NAME') }}}}\" and set NAME in the service's environment."
        )
    start = config.get('start_lsn')
    if _literal(start) and start and not re.fullmatch(r'[0-9A-Fa-f]+/[0-9A-Fa-f]+', str(start)):
        problems.append(f'{where}: start_lsn {start} is not a log position such as 0/16B3748.')
    settings = {k: v for k, v in config.items()
                if k in POSTGRES_SOURCE_SETTINGS and k not in ('batch_size', 'batch_timeout')}
    connector = dict(name=block.uuid, kind='postgres', config=settings)
    if config.get('batch_size'):
        connector['batch_size'] = config['batch_size']
    if config.get('batch_timeout'):
        connector['timeout_ms'] = int(float(config['batch_timeout']) * 1000)
    return connector


def _mysql_source_connector(block, config: Dict, where: str, problems: List[str]) -> Dict:
    """MySQL change capture (ADR-0048): the server, the tables, and its batches."""
    unknown = sorted(set(config) - MYSQL_SOURCE_SETTINGS)
    if unknown:
        problems.append(f'{where}: unknown MySQL source settings {", ".join(unknown)}.')
    if config.get('snapshot') not in (None, 'initial', 'never'):
        problems.append(f'{where}: MySQL snapshot is initial or never.')
    for key in ('host', 'database'):
        if not config.get(key):
            problems.append(f'{where}: MySQL source settings need {key}.')
    if not (config.get('user') or config.get('username')):
        problems.append(f'{where}: MySQL source settings need user.')
    if _literal(config.get('password')):
        problems.append(
            f"{where}: password is written in the file; use "
            f"\"{{{{ env_var('NAME') }}}}\" and set NAME in the service's environment."
        )
    server_id = config.get('server_id')
    if _literal(server_id) and server_id is not None and not (
        str(server_id).isdigit() and 0 < int(server_id) < 2 ** 32
    ):
        problems.append(f'{where}: server_id is a replica id from 1 to 4294967295.')
    settings = {k: v for k, v in config.items()
                if k in MYSQL_SOURCE_SETTINGS and k not in ('batch_size', 'batch_timeout')}
    connector = dict(name=block.uuid, kind='mysql', config=settings)
    if config.get('batch_size'):
        connector['batch_size'] = config['batch_size']
    if config.get('batch_timeout'):
        connector['timeout_ms'] = int(float(config['batch_timeout']) * 1000)
    return connector


def _clickhouse_sink_settings(config: Dict, capture_: Capture, where: str,
                              problems: List[str]) -> Dict:
    """
    MageML's ClickHouse sink names an io_config.yaml profile and export settings
    (`config: {table_name: ...}`): the profile's connection, with its variables kept as
    references, and the table become the engine's sink settings. `mirror` keeps a change
    capture source's tables (ADR-0049). A sink the Ingestion page makes names its connection
    instead (host, port, username, password, database, secure): the engine reads it.
    """
    direct = {'host', 'port', 'username', 'password', 'database', 'secure'}
    if config.get('host'):
        unknown = sorted(set(config) - direct - {'config', 'mirror'})
        if unknown:
            problems.append(f'{where}: unknown ClickHouse sink settings {", ".join(unknown)}.')
        if _literal(config.get('password')):
            problems.append(
                f"{where}: password is written in the file; use "
                f"\"{{{{ env_var('NAME') }}}}\" and set NAME in the service's environment."
            )
        export_config = config.get('config') or {}
        if not export_config.get('table_name'):
            problems.append(f'{where}: the ClickHouse sink needs config.table_name.')
        settings = {k: config[k] for k in direct if config.get(k) is not None}
        settings['table'] = export_config.get('table_name')
        _clickhouse_mirror(config, settings, where, problems)
        return {k: v for k, v in settings.items() if v is not None}
    unknown = sorted(set(config) - {'profile', 'config', 'mirror'})
    if unknown:
        problems.append(f'{where}: unknown ClickHouse sink settings {", ".join(unknown)}.')
    export_config = config.get('config') or {}
    extra = sorted(set(export_config) - CLICKHOUSE_EXPORT_SETTINGS)
    if extra:
        problems.append(
            f'{where}: services do not take these ClickHouse export settings: '
            f'{", ".join(extra)}.'
        )
    if not export_config.get('table_name'):
        problems.append(f'{where}: the ClickHouse sink needs config.table_name.')
    profile = config.get('profile') or 'default'
    path = capture_.project / 'io_config.yaml'
    try:
        connection = (
            compile_io_config(path.read_text(encoding='utf-8'), profile) if path.is_file() else None
        )
    except ValueError as error:
        problems.append(f'{where}: {error}')
        connection = None
    if connection is None:
        problems.append(f'{where}: io_config.yaml has no profile {profile}.')
        connection = {}
    interface = str(connection.get('CLICKHOUSE_INTERFACE') or 'http').lower()
    if interface not in ('http', 'https'):
        problems.append(f'{where}: CLICKHOUSE_INTERFACE {interface}: services use HTTP.')
    settings = {
        'host': connection.get('CLICKHOUSE_HOST'),
        'port': connection.get('CLICKHOUSE_PORT'),
        'username': connection.get('CLICKHOUSE_USERNAME'),
        'password': connection.get('CLICKHOUSE_PASSWORD'),
        'database': export_config.get('database') or connection.get('CLICKHOUSE_DATABASE'),
        'table': export_config.get('table_name'),
        'secure': interface == 'https',
        **{k: export_config[k] for k in ('auto_clean_name', 'case_sensitive',
                                          'allow_reserved_words') if k in export_config},
    }
    if not settings['host']:
        problems.append(f'{where}: profile {profile} has no CLICKHOUSE_HOST.')
    _clickhouse_mirror(config, settings, where, problems)
    return {k: v for k, v in settings.items() if v is not None}


# What the engine's MySQL sink takes from the export config of MageML's sink.
MYSQL_EXPORT_SETTINGS = {
    'table_name', 'schema_name', 'unique_constraints', 'unique_conflict_method',
    'auto_clean_name', 'case_sensitive', 'allow_reserved_words', 'if_exists',
}


def _mysql_sink_settings(config: Dict, capture_: Capture, where: str,
                         problems: List[str]) -> Dict:
    """
    MageML's MySQL sink names an io_config.yaml profile and export settings (`config:
    {table_name: ...}`): the profile's connection, its variables kept as references, and the
    table become the engine's sink settings. schema_name is the database.
    """
    unknown = sorted(set(config) - {'profile', 'config'})
    if unknown:
        problems.append(f'{where}: unknown MySQL sink settings {", ".join(unknown)}.')
    export_config = config.get('config') or {}
    extra = sorted(set(export_config) - MYSQL_EXPORT_SETTINGS)
    if extra:
        problems.append(
            f'{where}: services do not take these MySQL export settings: {", ".join(extra)}.'
        )
    if str(export_config.get('if_exists') or 'append').lower() != 'append':
        problems.append(f'{where}: a stream appends to its MySQL table; if_exists is append.')
    method = export_config.get('unique_conflict_method')
    if method is not None and str(method).upper() != 'UPDATE':
        problems.append(f'{where}: unique_conflict_method is UPDATE, not {method}.')
    if not export_config.get('table_name'):
        problems.append(f'{where}: the MySQL sink needs config.table_name.')
    profile = config.get('profile') or 'default'
    path = capture_.project / 'io_config.yaml'
    try:
        connection = (
            compile_io_config(path.read_text(encoding='utf-8'), profile) if path.is_file() else None
        )
    except ValueError as error:
        problems.append(f'{where}: {error}')
        connection = None
    if connection is None:
        problems.append(f'{where}: io_config.yaml has no profile {profile}.')
        connection = {}
    if str(connection.get('MYSQL_CONNECTION_METHOD') or 'direct').lower() != 'direct':
        problems.append(
            f'{where}: MYSQL_CONNECTION_METHOD {connection.get("MYSQL_CONNECTION_METHOD")}: '
            'services connect directly.'
        )
    settings = {
        'host': connection.get('MYSQL_HOST'),
        'port': connection.get('MYSQL_PORT'),
        'user': connection.get('MYSQL_USER'),
        'password': connection.get('MYSQL_PASSWORD'),
        'database': export_config.get('schema_name') or connection.get('MYSQL_DATABASE'),
        'table': export_config.get('table_name'),
        **{k: export_config[k] for k in ('unique_constraints', 'unique_conflict_method',
                                          'auto_clean_name', 'case_sensitive',
                                          'allow_reserved_words') if k in export_config},
    }
    for key, name in (('host', 'MYSQL_HOST'), ('user', 'MYSQL_USER'),
                      ('database', 'MYSQL_DATABASE')):
        if not settings[key]:
            problems.append(f'{where}: profile {profile} has no {name}.')
    return {k: v for k, v in settings.items() if v is not None}


# What the engine's SQL Server sink takes from the export config of MageML's sink.
MSSQL_EXPORT_SETTINGS = {
    'table_name', 'schema_name', 'unique_constraints', 'unique_conflict_method', 'if_exists',
}


def _mssql_sink_settings(config: Dict, capture_: Capture, where: str,
                         problems: List[str]) -> Dict:
    """
    MageML's SQL Server sink names an io_config.yaml profile and export settings (`config:
    {table_name: ...}`): the profile's connection, its variables kept as references, and the
    table become the engine's sink settings. A profile on pymssql (FreeTDS) encrypts when the
    server offers TLS, as FreeTDS does; others always, as ODBC's ENCRYPT=yes.
    """
    unknown = sorted(set(config) - {'profile', 'config'})
    if unknown:
        problems.append(f'{where}: unknown SQL Server sink settings {", ".join(unknown)}.')
    export_config = config.get('config') or {}
    extra = sorted(set(export_config) - MSSQL_EXPORT_SETTINGS)
    if extra:
        problems.append(
            f'{where}: services do not take these SQL Server export settings: '
            f'{", ".join(extra)}.'
        )
    if str(export_config.get('if_exists') or 'append').lower() != 'append':
        problems.append(f'{where}: a stream appends to its SQL Server table; if_exists is append.')
    method = export_config.get('unique_conflict_method')
    if method is not None and str(method).upper() not in ('UPDATE', 'IGNORE'):
        problems.append(f'{where}: unique_conflict_method is UPDATE or IGNORE, not {method}.')
    if method is not None and not export_config.get('unique_constraints'):
        problems.append(f'{where}: unique_conflict_method needs unique_constraints.')
    if not export_config.get('table_name'):
        problems.append(f'{where}: the SQL Server sink needs config.table_name.')
    profile = config.get('profile') or 'default'
    path = capture_.project / 'io_config.yaml'
    try:
        connection = (
            compile_io_config(path.read_text(encoding='utf-8'), profile) if path.is_file() else None
        )
    except ValueError as error:
        problems.append(f'{where}: {error}')
        connection = None
    if connection is None:
        problems.append(f'{where}: io_config.yaml has no profile {profile}.')
        connection = {}
    authentication = str(connection.get('MSSQL_AUTHENTICATION') or '').strip()
    if authentication and authentication.lower() != 'sqlpassword':
        problems.append(
            f'{where}: MSSQL_AUTHENTICATION {authentication}: services connect with a SQL '
            'Server login.'
        )
    if _literal(connection.get('MSSQL_PASSWORD')):
        problems.append(
            f"{where}: profile {profile} writes MSSQL_PASSWORD in io_config.yaml; use "
            f"\"{{{{ env_var('NAME') }}}}\" and set NAME in the service's environment."
        )
    driver = str(connection.get('MSSQL_DRIVER') or '').strip().lower()
    settings = {
        'host': connection.get('MSSQL_HOST'),
        'port': connection.get('MSSQL_PORT'),
        'database': connection.get('MSSQL_DATABASE'),
        'username': connection.get('MSSQL_USER'),
        'password': connection.get('MSSQL_PASSWORD'),
        'schema': (export_config.get('schema_name') or connection.get('MSSQL_SCHEMA')
                   or 'dbo'),
        'table': export_config.get('table_name'),
        'encrypt': 'optional' if driver in ('', 'pymssql', 'freetds') else True,
        **{k: export_config[k] for k in ('unique_constraints', 'unique_conflict_method')
           if k in export_config},
    }
    for key, name in (('host', 'MSSQL_HOST'), ('username', 'MSSQL_USER'),
                      ('database', 'MSSQL_DATABASE')):
        if not settings[key]:
            problems.append(f'{where}: profile {profile} has no {name}.')
    return {k: v for k, v in settings.items() if v is not None}


def _clickhouse_mirror(config: Dict, settings: Dict, where: str, problems: List[str]) -> None:
    mirror = config.get('mirror')
    if mirror is None:
        return
    if not isinstance(mirror, dict) or not mirror.get('key'):
        problems.append(f'{where}: mirror is {{key: [id], deletes: delete}}.')
    elif (mirror.get('deletes') or 'delete') != 'delete':
        problems.append(
            f'{where}: a ClickHouse mirror takes deletes: delete; ClickHouse replaces '
            'whole rows, and a soft delete would lose the columns a delete does not carry.'
        )
    settings['mirror'] = mirror


def _feast_sink_settings(config: Dict, where: str, problems: List[str]) -> Dict:
    unknown = sorted(set(config) - FEAST_SINK_SETTINGS)
    if unknown:
        problems.append(f'{where}: unknown Feast sink settings {", ".join(unknown)}.')
    if not config.get('push_source_name'):
        problems.append(f"{where}: a Feast sink needs push_source_name, the push source of "
                        'the feature view it writes.')
    if config.get('to', 'online') not in ('online', 'offline', 'online_and_offline'):
        problems.append(f'{where}: to is online, offline or online_and_offline.')
    # url, headers and the other settings are checked as for an HTTP sink.
    checked = _http_sink_settings(
        {k: v for k, v in config.items() if k in HTTP_SINK_SETTINGS}, where, problems,
    )
    return {**checked, **{k: config[k] for k in ('push_source_name', 'to') if k in config}}


def _stream_connector(block, kinds: Dict[str, str], role: str, pipeline, capture_: Capture,
                      problems: List[str]) -> Optional[Dict]:
    connector = _stream_connector_settings(block, kinds, role, pipeline, capture_, problems)
    if connector is not None and role == 'sink' and _marked_dead_letter(block, pipeline):
        connector['dead_letter'] = True
        limit = _sink_config(block, pipeline).get('stop_after_refused')
        if limit is not None:
            if isinstance(limit, bool) or not isinstance(limit, int) or limit < 0:
                problems.append(
                    f'Pipeline {pipeline.uuid}, sink {block.uuid}: stop_after_refused is a '
                    'number of messages refused in a row (0: never stop), not '
                    f'{limit!r}.'
                )
            else:
                connector['stop_after_refused'] = limit
    return connector


EVENT_HUBS_SETTINGS = {'connection_str', 'eventhub_name', 'consumer_group', 'batch_size',
                       'timeout_ms'}


def _event_hubs_connector(block, config: Dict, where: str, problems: List[str]) -> Dict:
    """
    Mage's Azure Event Hubs source, read through the namespace's Kafka endpoint (Standard
    tier and above): the event hub is the topic, the connection string the password. Blocks
    get {'data': <body text>}, as Mage's source hands them over.
    """
    unknown = sorted(set(config) - EVENT_HUBS_SETTINGS)
    if unknown:
        problems.append(f'{where}: unknown Azure Event Hubs settings {", ".join(unknown)}.')
    connection = config.get('connection_str')
    if not connection:
        problems.append(f'{where}: Azure Event Hubs needs connection_str.')
    elif _literal(connection):
        problems.append(
            f"{where}: connection_str is written in the file; use "
            f"\"{{{{ env_var('NAME') }}}}\" and set NAME in the service's environment."
        )
    if not config.get('eventhub_name'):
        problems.append(f'{where}: Azure Event Hubs needs eventhub_name.')
    settings = dict(
        event_hubs_connection_string=connection,
        topic=config.get('eventhub_name'),
        consumer_group=config.get('consumer_group') or '$Default',
        # Mage's source starts at the beginning of each partition.
        auto_offset_reset='earliest',
    )
    return dict(name=block.uuid, kind='kafka', config=settings,
                batch_size=config.get('batch_size') or 100,
                timeout_ms=config.get('timeout_ms'))


def _delivery(prefix: str, source: Dict, sinks: List[Dict], dead_letter: Optional[Dict],
              capture_: Capture, problems: List[str]) -> Optional[str]:
    """
    The stream's delivery from its Kafka or file source's `delivery` setting: exactly_once commits
    the source's positions with the sinks' writes in one transaction, a Kafka one (I-36) when
    every sink, dead letters included, is Kafka, or a PostgreSQL one when every one is
    PostgreSQL (EXACTLY_ONCE_POSTGRES.md). The engine's manifest check says the same
    (Stream::exactly_once_target).
    """
    delivery = (source.get('config') or {}).pop('delivery', None)
    if delivery in (None, '', 'at_least_once'):
        return None
    if delivery != 'exactly_once':
        problems.append(
            f'{prefix}: delivery is at_least_once or exactly_once, not {delivery!r}.'
        )
        return None
    files = source.get('kind') == 'object_storage'
    if source.get('kind') != 'kafka' and not files:
        problems.append(
            f'{prefix}: delivery: exactly_once needs a Kafka or file source; {source["name"]} '
            'is neither.'
        )
        return None
    outputs = [*sinks, *([dead_letter] if dead_letter else [])]
    kinds = {c.get('kind') for c in outputs}
    if files and kinds == {'kafka'}:
        problems.append(
            f'{prefix}: delivery: exactly_once from files writes into PostgreSQL, Iceberg or '
            'Delta, which keep the files\' positions with the rows; into Kafka it is at least '
            'once.'
        )
        return None
    if kinds == {'kafka'}:
        capture_.notes.append(
            f'{prefix} writes exactly once: the sinks\' messages and the source\'s offsets '
            'commit in one Kafka transaction, about once a second, so consumers that read with '
            'isolation.level=read_committed see each output once, through crashes and '
            'rebalances. The sinks must be on the source\'s cluster.'
        )
        return 'exactly_once'
    if kinds == {'postgres'}:
        capture_.notes.append(
            f'{prefix} writes exactly once: the sinks\' rows and the source\'s next offsets '
            'commit in one PostgreSQL transaction, about once a second, and each partition '
            'starts where mageml_stream_positions (in the first sink\'s schema) says, through '
            'crashes and rebalances. The sinks must write to one database as one user.'
        )
        return 'exactly_once'
    if kinds in ({'iceberg'}, {'delta'}):
        table = 'Iceberg' if kinds == {'iceberg'} else 'Delta'
        if len(outputs) > 1:
            problems.append(
                f'{prefix}: delivery: exactly_once into {table} commits one table with the '
                f'source\'s positions, so the stream has one {table} sink and no dead letters.'
            )
            return None
        kept = (
            'sets the source\'s next offsets as table properties' if table == 'Iceberg' else
            'keeps the source\'s next offsets in the table\'s log (as application '
            'transactions)'
        )
        capture_.notes.append(
            f'{prefix} writes exactly once: each {table} commit appends the batches\' data '
            f'files and {kept}, and each partition starts where the table says, through '
            'crashes and rebalances.'
        )
        return 'exactly_once'
    listed = ', '.join(f'{c["name"]} ({c.get("kind")})' for c in outputs)
    problems.append(
        f'{prefix}: delivery: exactly_once needs every sink, dead letters included, to be '
        'Kafka (on the source\'s cluster), every one to be PostgreSQL (on one database), or '
        'one Iceberg or Delta sink: '
        f'the outputs commit in one transaction with the source\'s positions; this stream '
        f'writes to {listed}.'
    )
    return None


def _python_sink_types() -> Set[str]:
    from mage_ai.streaming.constants import SinkType

    return {sink_type.value for sink_type in SinkType}


# Sink types MageML's Python executor writes, for the engine's Python sink.
PYTHON_SINK_TYPES = _python_sink_types()


def _python_sink_connector(block, connector_type: str, config: Dict, capture_: Capture,
                           where: str, problems: List[str]) -> Dict:
    """
    A sink the engine has no connector for: MageML's own sink class, run in the service's
    Python worker. A generic_io sink (a warehouse through mage_ai.io) gets its io_config.yaml
    profile in its settings, env_var() kept as references the service fills in, so neither
    the file nor its other profiles go into the service. Secrets written as values stop the
    export.
    """
    settings = dict(config, connector_type=connector_type)
    from mage_ai.streaming.constants import GENERIC_IO_SINK_TYPES

    def secret(key) -> bool:
        # A key file's path or an access key's id is not the secret itself.
        name = str(key).upper()
        return bool(TABLE_SECRETS.search(name)) and not name.endswith(('_ID', 'PATH'))

    if connector_type in {str(getattr(t, 'value', t)) for t in GENERIC_IO_SINK_TYPES}:
        profile = config.get('profile') or 'default'
        path = capture_.project / 'io_config.yaml'
        try:
            profile_settings = (
                compile_io_config(path.read_text(encoding='utf-8'), profile)
                if path.is_file()
                else None
            )
        except ValueError as error:
            problems.append(f'{where}: {error}')
            profile_settings = {}
        if profile_settings is None:
            problems.append(f'{where}: io_config.yaml has no profile {profile}.')
            profile_settings = {}
        for key, value in list(profile_settings.items()):
            if secret(key) and _literal(value) and capture_.local:
                # A run on this machine: the engine's environment holds it (Capture.local).
                variable = _local_variable(block.uuid, ['io_config', str(key)])
                capture_.local_env[variable] = str(value)
                profile_settings[key] = {'$parts': [{'env': variable}]}
            elif secret(key) and _literal(value):
                problems.append(
                    f"{where}: profile {profile} writes {key} in io_config.yaml; use "
                    f"\"{{{{ env_var('NAME') }}}}\" and set NAME in the service's environment."
                )
        settings['io_config'] = profile_settings
    for key, value in config.items():
        if secret(key) and _literal(value) and not capture_.local:
            problems.append(
                f"{where}: {key} is written in the file; use \"{{{{ env_var('NAME') }}}}\" "
                "and set NAME in the service's environment."
            )
    return dict(name=block.uuid, kind='python', config=dict(block=block.uuid, sink=settings))


def _project_relative(path: Path, capture_: Capture) -> str:
    try:
        return str(path.relative_to(capture_.project.resolve()))
    except ValueError:
        return str(path)


def _sink_config(block, pipeline) -> Dict:
    """A YAML sink's settings; empty when they cannot be read (the export says why)."""
    try:
        return compile_stream_config(Path(block.file_path).read_text(encoding='utf-8'),
                                     getattr(pipeline, 'variables', None)) or {}
    except (OSError, ValueError):
        return {}


def _marked_dead_letter(block, pipeline) -> bool:
    """Whether a YAML sink sets `dead_letter: true`."""
    return bool(_sink_config(block, pipeline).get('dead_letter'))


MAPPING_SETTINGS = {
    'serde_config': '{serialization_method: JSON}',
    'consume_config': '{exclusive: false}',
    'sasl_config': '{mechanism: PLAIN, username: ..., password: ...}',
    'ssl_config': '{cafile: ...}',
}


# Settings that hold secrets, by name (a password, a token, a key, a connection string or a
# NATS nkey seed).
SECRET_SETTING = re.compile(
    r'(^|_)(password|passwd|secret|token|api_key|access_key|secret_key|private_key|'
    r'connection_str|connection_string|seed|seed_str)$',
    re.IGNORECASE,
)
# Settings that are a list with a secret at a position: NATS user_credentials [user, password].
LIST_SECRETS = {'user_credentials': 1}
# Settings that name a file on this machine, and how a local run passes it to the engine.
LOCAL_FILE_SETTINGS = {
    'path_to_credentials_json_file': 'GOOGLE_APPLICATION_CREDENTIALS',
}
# Settings read as a file's contents: the engine reads the PEM from the environment.
LOCAL_FILE_CONTENTS = {'ca_cert'}


def _local_variable(block_uuid: str, path: List[str]) -> str:
    name = '_'.join([block_uuid, *path])
    return 'MAGE_LOCAL_' + re.sub(r'[^A-Za-z0-9]+', '_', name).strip('_').upper()


def _localized(config, block_uuid: str, capture_: Capture, where: str,
               problems: List[str], path: Optional[List[str]] = None):
    """
    A local run's settings (Capture.local): each secret written in the file becomes a
    reference to a variable the engine is started with, a credentials file the variable its
    client reads, a certificate file its contents through a variable; acknowledging on
    receipt (RabbitMQ auto_ack) is left out, since the engine acknowledges after its sinks.
    A service image refuses all of these instead.
    """
    path = path or []
    if not isinstance(config, dict):
        return config
    found = {}
    for key, value in config.items():
        here = [*path, str(key)]
        if isinstance(value, dict) and '$parts' not in value:
            if key == 'consume_config' and value.get('auto_ack'):
                value = {k: v for k, v in value.items() if k != 'auto_ack'}
                capture_.notes.append(
                    f'{where}: consume_config.auto_ack is left out: the engine acknowledges '
                    'each message after the sinks took it.')
            found[key] = _localized(value, block_uuid, capture_, where, problems, here)
        elif key in LOCAL_FILE_SETTINGS and isinstance(value, str) and value:
            variable = LOCAL_FILE_SETTINGS[key]
            known = capture_.local_env.get(variable)
            if known not in (None, value):
                problems.append(f'{where}: {key} names {value}, and another block names '
                                f'{known}; a run on this machine reads one {variable}.')
            capture_.local_env[variable] = os.path.abspath(value)
        elif key in LOCAL_FILE_CONTENTS and isinstance(value, str) and value \
                and os.path.isfile(value):
            variable = _local_variable(block_uuid, here)
            with open(value, encoding='utf-8') as file:
                capture_.local_env[variable] = file.read()
            found[key] = {'$parts': [{'env': variable}]}
        elif SECRET_SETTING.search(str(key)) and isinstance(value, (str, int)) \
                and value not in ('', None) and not isinstance(value, bool):
            variable = _local_variable(block_uuid, here)
            capture_.local_env[variable] = str(value)
            found[key] = {'$parts': [{'env': variable}]}
        elif key in LIST_SECRETS and isinstance(value, (list, tuple)) \
                and len(value) > LIST_SECRETS[key] and _literal(value[LIST_SECRETS[key]]):
            variable = _local_variable(block_uuid, here)
            capture_.local_env[variable] = str(value[LIST_SECRETS[key]])
            found[key] = [*value]
            found[key][LIST_SECRETS[key]] = {'$parts': [{'env': variable}]}
        else:
            found[key] = value
    return found


def _protobuf_serde(classpath: str, project: Path, where: str,
                    problems: List[str]) -> Optional[Dict]:
    """
    Mage's PROTOBUF serde for the engine: the message class named by schema_classpath
    (`package.module.Class`, imported as Mage's Kafka source imports it), as its full name and
    the FileDescriptorSet of its file and every file that file imports, base64. The manifest
    carries the descriptors, so neither the class nor protobuf is needed where the engine runs.
    """
    module_name, _, class_name = classpath.rpartition('.')
    added = [str(folder) for folder in (project, project.parent) if str(folder) not in sys.path]
    sys.path.extend(added)
    try:
        if not module_name:
            raise ImportError('it names no module')
        descriptor = getattr(importlib.import_module(module_name), class_name).DESCRIPTOR
        from google.protobuf import descriptor_pb2
    except Exception as error:  # noqa: BLE001 - any failure of the user's module is reported
        problems.append(
            f'{where}: schema_classpath {classpath} could not be imported here: {error}.')
        return None
    finally:
        for folder in added:
            sys.path.remove(folder)
    files: Dict[str, object] = {}

    def add(file) -> None:
        if file.name in files:
            return
        for dependency in file.dependencies:
            add(dependency)
        proto = descriptor_pb2.FileDescriptorProto()
        file.CopyToProto(proto)
        files[file.name] = proto

    add(descriptor.file)
    descriptor_set = descriptor_pb2.FileDescriptorSet(file=list(files.values()))
    return dict(serialization_method='PROTOBUF', message=descriptor.full_name,
                descriptor_set=base64.b64encode(descriptor_set.SerializeToString()).decode())


def _stream_connector_settings(block, kinds: Dict[str, str], role: str, pipeline,
                               capture_: Capture, problems: List[str]) -> Optional[Dict]:
    where = f'Pipeline {pipeline.uuid}, {role} {block.uuid}'
    language = str(getattr(block.language, 'value', block.language))
    path = Path(block.file_path).resolve()
    if language == 'python' and path.is_file():
        # A source or sink written in Python runs in a Python worker of its own
        # (stream_python_source, stream_python_sink).
        capture_.files.add(path)
        return dict(name=block.uuid, kind='python', config=dict(
            block=block.uuid, file=_project_relative(path, capture_)))
    if language != 'yaml':
        problems.append(
            f'{where} is written in {language}; services run stream {role}s set up in YAML '
            f'({", ".join(sorted(kinds))}). Custom Python {role}s come later.'
        )
        return None
    if not path.is_file():
        problems.append(f'{where}: its file {path} is missing.')
        return None
    capture_.stream_files.add(path)
    try:
        config = compile_stream_config(
            path.read_text(encoding='utf-8'), getattr(pipeline, 'variables', None)
        )
    except ValueError as error:
        problems.append(f'{where}: {error}')
        return None
    # Settings that are mappings: anything else crashed further on with an AttributeError
    # instead of saying so (I-779).
    for key in MAPPING_SETTINGS:
        if key in config and config[key] is not None and not isinstance(config[key], dict):
            problems.append(f'{where}: {key} is a mapping of settings, such as '
                            f'{MAPPING_SETTINGS[key]}.')
            config.pop(key)
    if capture_.local:
        config = _localized(config, block.uuid, capture_, where, problems)
    connector_type = config.pop('connector_type', None)
    # Read by _stream_connector; not connector settings.
    dead_letter = config.pop('dead_letter', None)
    if config.pop('stop_after_refused', None) is not None and not dead_letter:
        problems.append(f'{where}: stop_after_refused goes on the dead-letter sink '
                        '(dead_letter: true); this sink is not one.')
    # Read by _event_time; not a connector setting.
    config.pop('event_time', None)
    # Read by sample capture, which redacts them; not a connector setting.
    config.pop('secret_fields', None)
    if connector_type not in kinds and role != 'source' and connector_type in PYTHON_SINK_TYPES:
        return _python_sink_connector(block, connector_type, config, capture_, where, problems)
    if connector_type not in kinds:
        problems.append(
            f'{where} uses the {connector_type or "unnamed"} connector; services run '
            f'{", ".join(sorted(kinds))} {role}s now, and {STREAM_PLANNED}.'
        )
        return None
    kind = kinds[connector_type]
    if kind == 'stdout':
        return dict(name=block.uuid, kind=kind, config={})
    if kind == 'http' and role == 'source':
        if connector_type == 'amplitude':
            # Amplitude retries an event for hours and cannot send an Idempotency-Key: its
            # uuid identifies it. User payloads have none and are not deduplicated.
            config = dict(dict(idempotency_key_field='uuid'), **config)
        return dict(name=block.uuid, kind=kind,
                    config=_webhook_settings(config, where, problems))
    if kind == 'http':
        return dict(name=block.uuid, kind=kind,
                    config=_http_sink_settings(config, where, problems))
    if kind == 'feast':
        return dict(name=block.uuid, kind=kind,
                    config=_feast_sink_settings(config, where, problems))
    if kind == 'amplitude':
        return dict(name=block.uuid, kind=kind,
                    config=_amplitude_sink_settings(config, where, problems))
    if connector_type == 'azure_event_hub':
        return _event_hubs_connector(block, config, where, problems)
    if kind == 'rabbitmq':
        return _rabbitmq_connector(block, role, config, where, problems)
    if kind == 'nats':
        return _nats_connector(block, role, config, where, problems)
    if kind == 'mongodb':
        return _mongodb_connector(block, role, config, where, problems)
    if kind == 'ibm_mq':
        return _ibm_mq_connector(block, role, config, where, problems)
    if kind == 'object_storage' and role == 'source':
        return _file_source_connector(block, config, where, problems)
    if kind == 'object_storage':
        return _object_storage_connector(block, connector_type, config, where, problems)
    if kind == 'search':
        return _search_connector(block, connector_type, config, where, problems)
    if kind == 'influxdb' and role == 'source':
        return _influxdb_source_connector(block, config, where, problems)
    if kind == 'influxdb':
        return _influxdb_connector(block, config, where, problems)
    if kind == 'iceberg':
        return _iceberg_connector(block, config, where, problems)
    if connector_type == 'azure_data_lake':
        return _azure_data_lake_connector(block, config, where, problems)
    if kind == 'delta':
        return _delta_connector(block, config, where, problems)
    if kind == 'activemq':
        return _activemq_connector(block, role, config, where, problems)
    if kind == 'pubsub':
        return _pubsub_connector(block, role, config, where, problems)
    if kind == 'sqs':
        return _sqs_connector(block, config, where, problems)
    if kind == 'kinesis' and role == 'source':
        return _kinesis_source_connector(block, config, where, problems)
    if kind == 'kinesis':
        return _kinesis_sink_connector(block, config, where, problems)
    if kind == 'postgres' and role == 'source':
        return _postgres_source_connector(block, config, where, problems)
    if kind == 'mysql' and role == 'source':
        return _mysql_source_connector(block, config, where, problems)
    if kind == 'mysql':
        return dict(name=block.uuid, kind='mysql',
                    config=_mysql_sink_settings(config, capture_, where, problems))
    if kind == 'mssql':
        return dict(name=block.uuid, kind='mssql',
                    config=_mssql_sink_settings(config, capture_, where, problems))
    if kind == 'postgres':
        return dict(name=block.uuid, kind='postgres',
                    config=_postgres_sink_settings(config, where, problems))
    if kind == 'clickhouse':
        return dict(name=block.uuid, kind='clickhouse',
                    config=_clickhouse_sink_settings(config, capture_, where, problems))
    if role == 'source':
        if config.get('include_metadata') and str(
            (config.get('serde_config') or {}).get('serialization_method') or ''
        ).upper() == 'RAW_VALUE':
            problems.append(
                f'{where}: include_metadata with RAW_VALUE is not supported by services: the '
                'bytes cannot go in the JSON message its metadata wraps.'
            )
        serde = config.get('serde_config') or {}
        method = str(serde.get('serialization_method') or 'JSON').upper()
        if method == 'AVRO':
            # Decoded by the engine with the schemas of the registry, to JSON for the blocks.
            if not serde.get('schema_registry_url'):
                problems.append(f'{where}: AVRO messages need serde_config.schema_registry_url.')
            config['serde_config'] = {
                k: v for k, v in serde.items()
                if k in ('serialization_method', 'schema_registry_url',
                         'schema_registry_username', 'schema_registry_password') and v
            }
        elif method == 'RAW_VALUE':
            # The blocks get each message's bytes, as in Mage.
            config['serde_config'] = dict(serialization_method='RAW_VALUE')
        elif method == 'PROTOBUF' and serde.get('schema_classpath'):
            # Decoded by the engine with the class's descriptors, to MessageToDict's JSON.
            protobuf = _protobuf_serde(str(serde['schema_classpath']), capture_.project,
                                       where, problems)
            if protobuf:
                config['serde_config'] = protobuf
            else:
                config.pop('serde_config', None)
        else:
            # PROTOBUF without schema_classpath: Mage reads the messages as JSON.
            if method not in ('JSON', 'PROTOBUF'):
                problems.append(
                    f'{where}: {method} messages are not supported by services yet; services '
                    'read JSON messages, text, raw bytes (RAW_VALUE), Avro with a schema '
                    'registry, and Protobuf.'
                )
            config.pop('serde_config', None)
        offset = config.get('offset')
        if offset:
            # The listed partitions start there when the consumer group has nothing
            # committed for them; then the committed position wins.
            if not isinstance(offset, dict) or not offset.get('partitions'):
                problems.append(
                    f'{where}: offset needs partitions, a list of {{topic, partition}}, as in '
                    'MageML.'
                )
            elif str(offset.get('type') or 'beginning') not in (
                    'beginning', 'end', 'int', 'timestamp'):
                problems.append(
                    f'{where}: offset type {offset.get("type")} is not beginning, end, int or '
                    'timestamp.'
                )
        else:
            config.pop('offset', None)
        if not config.get('include_metadata'):
            config.pop('include_metadata', None)
        allowed = KAFKA_SOURCE_SETTINGS
    else:
        allowed = KAFKA_SINK_SETTINGS
        key, envelope = config.get('key'), config.get('envelope')
        if key is not None and (not isinstance(key, str) or not all(key.split('.'))):
            problems.append(f'{where}: key is the name of the message\'s field whose value keys '
                            f'the Kafka message, such as customer_id or card.id, not {key!r}.')
        if envelope is not None and not isinstance(envelope, bool):
            problems.append(f'{where}: envelope is true or false, not {envelope!r}.')
    return dict(
        name=block.uuid, kind=kind, config=_kafka_settings(config, allowed, where, problems),
        batch_size=config.get('batch_size'), timeout_ms=config.get('timeout_ms'),
    )

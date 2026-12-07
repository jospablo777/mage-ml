"""
Delta Sharing of registered datasets (DELTA_SHARING.md): shares in shares.yaml, read by
recipients with the delta-sharing client through the open protocol that
server/api/delta_sharing.py serves.

    shares:
      - name: partners
        tables:
          - dataset: daily_sales        # a registered dataset (datasets.yaml)
            schema: sales               # default: default
            name: daily_sales           # default: the dataset id
            include_tagged: []          # tagged columns (column_tags.py) shared anyway
        recipients: [acme]

A recipient's bearer token reads its share only; only its SHA-256 is kept, in
.mage/sharing/tokens.json (out of git). A table's version is the id of the block run that
published it; its file is that run's Parquet output, without the tagged columns the share
does not include.
"""
import base64
import hashlib
import hmac
import json
import os
import re
import secrets
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import yaml

FILE = 'shares.yaml'
STATE_DIR = Path('.mage') / 'sharing'
NAME = re.compile(r'^[A-Za-z][A-Za-z0-9_-]{0,127}$')
URL_SECONDS = 3600
DEFAULT_TOKEN_DAYS = 365


class SharingError(Exception):
    def __init__(self, message: str, code: str = 'INVALID_PARAMETER_VALUE', status: int = 400):
        super().__init__(message)
        self.code = code
        self.status = status


def not_found(message: str) -> SharingError:
    return SharingError(message, 'RESOURCE_DOES_NOT_EXIST', 404)


# ------------------------------------------------------------ shares.yaml

def load(repo_path: str) -> List[Dict[str, Any]]:
    path = Path(repo_path) / FILE
    if not path.is_file():
        return []
    try:
        document = yaml.safe_load(path.read_text(encoding='utf-8')) or {}
    except yaml.YAMLError as error:
        raise SharingError(f'{FILE} is not valid YAML: {error}')
    shares = document.get('shares') if isinstance(document, dict) else None
    if shares is None:
        return []
    if not isinstance(shares, list):
        raise SharingError(f'{FILE}: shares is a list.')
    found, names = [], set()
    for number, share in enumerate(shares, start=1):
        if not isinstance(share, dict) or not NAME.match(str(share.get('name') or '')):
            raise SharingError(f'{FILE}: share {number} needs a name (letters, digits, _ -).')
        if share['name'] in names:
            raise SharingError(f'{FILE}: share {share["name"]} is there twice.')
        names.add(share['name'])
        tables, seen = [], set()
        for table in share.get('tables') or []:
            if not isinstance(table, dict) or not table.get('dataset'):
                raise SharingError(f'Share {share["name"]}: each table names its dataset.')
            entry = dict(
                dataset=str(table['dataset']),
                schema=str(table.get('schema') or 'default'),
                name=str(table.get('name') or table['dataset']),
                include_tagged=[str(c) for c in (table.get('include_tagged') or [])],
            )
            for key in ('schema', 'name'):
                if not NAME.match(entry[key]):
                    raise SharingError(f'Share {share["name"]}: {key} {entry[key]!r} is '
                                       'letters, digits, _ and -.')
            if (entry['schema'], entry['name']) in seen:
                raise SharingError(f'Share {share["name"]}: table {entry["schema"]}.'
                                   f'{entry["name"]} is there twice.')
            seen.add((entry['schema'], entry['name']))
            tables.append(entry)
        recipients = share.get('recipients') or []
        if not isinstance(recipients, list) or \
                not all(NAME.match(str(r)) for r in recipients):
            raise SharingError(f'Share {share["name"]}: recipients is a list of names.')
        found.append(dict(name=share['name'], tables=tables,
                          recipients=[str(r) for r in recipients]))
    return found


def share(repo_path: str, name: str) -> Dict[str, Any]:
    found = next((s for s in load(repo_path) if s['name'] == name), None)
    if found is None:
        raise not_found(f'No share {name}.')
    return found


def table(repo_path: str, share_name: str, schema: str, name: str) -> Dict[str, Any]:
    found = next((t for t in share(repo_path, share_name)['tables']
                  if t['schema'] == schema and t['name'] == name), None)
    if found is None:
        raise not_found(f'No table {schema}.{name} in share {share_name}.')
    return found


def share_id(repo_path: str, share_name: str) -> str:
    """Stable ids, as the protocol asks: from the project and the names."""
    from mage_ai.data_preparation.repo_manager import get_project_uuid

    return _uuid(f'{get_project_uuid()}/{share_name}')


def table_id(repo_path: str, share_name: str, entry: Dict[str, Any]) -> str:
    from mage_ai.data_preparation.repo_manager import get_project_uuid

    return _uuid(f'{get_project_uuid()}/{share_name}/{entry["schema"]}/{entry["name"]}')


def _uuid(text: str) -> str:
    import uuid

    return str(uuid.uuid5(uuid.NAMESPACE_URL, text))


# ------------------------------------------------------------ tokens

def _state(repo_path: str) -> Path:
    folder = Path(repo_path) / STATE_DIR
    folder.mkdir(parents=True, exist_ok=True)
    return folder


def _hash(token: str) -> str:
    return hashlib.sha256(token.encode('utf-8')).hexdigest()


def _tokens(repo_path: str) -> Dict[str, Dict[str, Any]]:
    path = _state(repo_path) / 'tokens.json'
    if not path.is_file():
        return {}
    try:
        return json.loads(path.read_text(encoding='utf-8'))
    except ValueError:
        return {}


def _write_private(path: Path, text: str) -> None:
    temporary = path.with_suffix('.tmp')
    descriptor = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(descriptor, 'w', encoding='utf-8') as file:
        file.write(text)
    os.replace(temporary, path)


def issue_token(repo_path: str, share_name: str, recipient: str,
                days: int = DEFAULT_TOKEN_DAYS, endpoint: Optional[str] = None) -> Dict[str, Any]:
    """A new token for a recipient of a share, as a profile file (shown once)."""
    found = share(repo_path, share_name)
    if recipient not in found['recipients']:
        raise SharingError(f'{recipient} is not a recipient of share {share_name} '
                           f'(recipients: {", ".join(found["recipients"]) or "none"}).')
    if days < 1:
        raise SharingError('A token lasts at least a day.')
    token = secrets.token_urlsafe(32)
    expires = datetime.now(timezone.utc).replace(microsecond=0) + timedelta(days=days)
    with _tokens_locked(repo_path):
        tokens = _tokens(repo_path)
        tokens[_hash(token)] = dict(share=share_name, recipient=recipient,
                                    expires=expires.isoformat(), created=_now().isoformat())
        _write_private(_state(repo_path) / 'tokens.json', json.dumps(tokens, indent=1))
    return dict(
        shareCredentialsVersion=1,
        endpoint=endpoint or default_endpoint(),
        bearerToken=token,
        expirationTime=expires.strftime('%Y-%m-%dT%H:%M:%S.0Z'),
    )


def overview(repo_path: str) -> List[Dict[str, Any]]:
    """
    Each share with its tables (the dataset each is, the version recipients read, or why it
    has none) and its recipients (how many tokens, until when): what `mage shares` prints and
    the Shares page shows. Never a token or its hash.
    """
    tokens = _tokens(repo_path)
    found = []
    for listed in load(repo_path):
        tables = []
        for entry in listed['tables']:
            table = dict(schema=entry['schema'], name=entry['name'], dataset=entry['dataset'],
                         version=None, problem=None)
            try:
                _dataset, version, _path = published(repo_path, entry)
                table['version'] = version
            except SharingError as error:
                table['problem'] = str(error)
            tables.append(table)
        recipients = []
        for name in listed['recipients']:
            held = [t for t in tokens.values()
                    if t.get('share') == listed['name'] and t.get('recipient') == name]
            recipients.append(dict(
                name=name,
                tokens=len(held),
                expires=max((t['expires'] for t in held), default=None),
            ))
        found.append(dict(name=listed['name'], tables=tables, recipients=recipients))
    return found


def revoke(repo_path: str, share_name: str, recipient: str) -> int:
    with _tokens_locked(repo_path):
        tokens = _tokens(repo_path)
        kept = {h: t for h, t in tokens.items()
                if not (t.get('share') == share_name and t.get('recipient') == recipient)}
        _write_private(_state(repo_path) / 'tokens.json', json.dumps(kept, indent=1))
    return len(tokens) - len(kept)


def _tokens_locked(repo_path: str):
    from mage_ai.shared.file_lock import locked

    return locked(str(_state(repo_path) / 'tokens.lock'))


def recipient_of(repo_path: str, authorization: Optional[str]) -> Dict[str, Any]:
    """The share and recipient of a request's bearer token; refused (401) otherwise, and
    when the recipient is no longer listed in shares.yaml."""
    if not authorization or not authorization.lower().startswith('bearer '):
        raise SharingError('A bearer token is required.', 'UNAUTHENTICATED', 401)
    found = _tokens(repo_path).get(_hash(authorization[7:].strip()))
    if not found or datetime.fromisoformat(found['expires']) < _now():
        raise SharingError('The token is not valid or has expired.', 'UNAUTHENTICATED', 401)
    try:
        listed = share(repo_path, found['share'])
    except SharingError:
        raise SharingError('The token is not valid or has expired.', 'UNAUTHENTICATED', 401)
    if found['recipient'] not in listed['recipients']:
        raise SharingError('The token is not valid or has expired.', 'UNAUTHENTICATED', 401)
    return found


def default_endpoint() -> str:
    from mage_ai.settings.server import MAGE_PUBLIC_HOST

    return f'{(MAGE_PUBLIC_HOST or "http://localhost:6789").rstrip("/")}/delta-sharing'


def _now() -> datetime:
    return datetime.now(timezone.utc)


# ------------------------------------------------------------ tables

def published(repo_path: str, entry: Dict[str, Any]) -> Tuple[Dict[str, Any], int, str]:
    """A shared table's dataset, version (the publishing block run's id) and Parquet file."""
    from mage_ai.data_preparation import datasets
    from mage_ai.data_preparation.models.pipeline import Pipeline

    dataset = next((d for d in datasets.load(repo_path) if d['id'] == entry['dataset']), None)
    if dataset is None:
        raise not_found(f'The dataset {entry["dataset"]} of table {entry["name"]} is no '
                        'longer registered.')
    run = next((r for r in datasets._latest_runs(dataset['pipeline'], dataset['block'], 50)
                if datasets._status(r) == 'completed'), None)
    if run is None:
        raise not_found(f'Table {entry["name"]} has no published data yet.')
    pipeline = Pipeline.get(dataset['pipeline'], repo_path=repo_path, check_if_exists=True)
    if pipeline is None:
        raise not_found(f'Table {entry["name"]}: its pipeline is gone.')
    variable = pipeline.variable_manager.get_variable_object(
        dataset['pipeline'], dataset['block'], dataset['output'],
        partition=run.pipeline_run.execution_partition,
    )
    path = os.path.join(variable.variable_path, 'data.parquet')
    if not os.path.isfile(path):
        raise not_found(f'Table {entry["name"]}: its published data is not stored.')
    return dataset, run.id, path


def shared_file(repo_path: str, entry: Dict[str, Any]) -> Tuple[int, str]:
    """The version and the file recipients read: the published file, or a copy without the
    tagged columns the table does not include."""
    import pyarrow.parquet as pq

    from mage_ai.data_preparation import column_tags

    dataset, version, path = published(repo_path, entry)
    # Its own tags and those carried from upstream datasets by name.
    tagged = set(column_tags.tagged_columns(repo_path, dataset['pipeline'], dataset['block'])) \
        - set(entry['include_tagged'])
    names = pq.read_schema(path).names
    dropped = [n for n in names if n in tagged]
    if not dropped:
        return version, path
    copy = _state(repo_path) / 'files' / f'{dataset["id"]}-{version}-' \
        f'{hashlib.sha256(",".join(sorted(dropped)).encode()).hexdigest()[:12]}.parquet'
    if not copy.is_file():
        copy.parent.mkdir(parents=True, exist_ok=True)
        kept = [n for n in names if n not in tagged]
        temporary = copy.with_suffix('.tmp')
        pq.write_table(pq.read_table(path, columns=kept), temporary, compression='zstd')
        os.replace(temporary, copy)
        _prune_copies(repo_path, dataset['id'], keep=copy.name)
    return version, str(copy)


def _prune_copies(repo_path: str, dataset_id: str, keep: str) -> None:
    for old in (_state(repo_path) / 'files').glob(f'{dataset_id}-*.parquet'):
        if old.name != keep:
            old.unlink(missing_ok=True)


SPARK_TYPES = {
    'bool': 'boolean', 'int8': 'byte', 'int16': 'short', 'int32': 'integer',
    'int64': 'long', 'uint8': 'short', 'uint16': 'integer', 'uint32': 'long',
    'uint64': 'long', 'halffloat': 'float', 'float': 'float', 'double': 'double',
    'string': 'string', 'large_string': 'string', 'string_view': 'string',
    'binary': 'binary', 'large_binary': 'binary', 'date32[day]': 'date',
}


def spark_type(arrow_type) -> Any:
    """An Arrow type as a Spark SQL type, the form of the protocol's schemaString."""
    import pyarrow as pa
    import pyarrow.types as types

    if types.is_timestamp(arrow_type):
        return 'timestamp' if arrow_type.tz else 'timestamp_ntz'
    if types.is_decimal(arrow_type):
        return f'decimal({arrow_type.precision},{arrow_type.scale})'
    if types.is_date(arrow_type):
        return 'date'
    if types.is_list(arrow_type) or types.is_large_list(arrow_type):
        return dict(type='array', elementType=spark_type(arrow_type.value_type),
                    containsNull=True)
    if types.is_struct(arrow_type):
        return dict(type='struct', fields=[_field(arrow_type.field(i))
                                            for i in range(arrow_type.num_fields)])
    if types.is_map(arrow_type):
        return dict(type='map', keyType=spark_type(arrow_type.key_type),
                    valueType=spark_type(arrow_type.item_type), valueContainsNull=True)
    if types.is_dictionary(arrow_type):
        return spark_type(arrow_type.value_type)
    if isinstance(arrow_type, pa.DataType) and str(arrow_type) in SPARK_TYPES:
        return SPARK_TYPES[str(arrow_type)]
    return 'string'


def _field(field) -> Dict[str, Any]:
    return dict(name=field.name, type=spark_type(field.type), nullable=True, metadata={})


def metadata(repo_path: str, share_name: str, entry: Dict[str, Any]) -> Tuple[int, Dict]:
    """The table's version and its metaData action."""
    import pyarrow.parquet as pq

    version, path = shared_file(repo_path, entry)
    schema = pq.read_schema(path)
    fields = [_field(f) for f in schema if not f.name.startswith('__index_level_')]
    return version, dict(
        id=table_id(repo_path, share_name, entry),
        name=entry['name'],
        format=dict(provider='parquet', options={}),
        schemaString=json.dumps(dict(type='struct', fields=fields)),
        partitionColumns=[],
        configuration={},
        version=version,
    )


def file_action(repo_path: str, share_name: str, entry: Dict[str, Any], base_url: str,
                version: int) -> Dict[str, Any]:
    import pyarrow.parquet as pq

    _version, path = shared_file(repo_path, entry)
    rows = pq.read_metadata(path).num_rows
    size = os.path.getsize(path)
    expires = int(time.time()) + URL_SECONDS
    token = sign(repo_path, dict(share=share_name, schema=entry['schema'],
                                 table=entry['name'], path=path, size=size, exp=expires))
    return dict(
        url=f'{base_url.rstrip("/")}/files/{token}',
        id=hashlib.sha256(f'{path}:{size}'.encode()).hexdigest(),
        partitionValues={},
        size=size,
        stats=json.dumps(dict(numRecords=rows)),
        version=version,
        expirationTimestamp=expires * 1000,
    )


# ------------------------------------------------------------ signed file URLs

def _secret(repo_path: str) -> bytes:
    path = _state(repo_path) / 'secret'
    if not path.is_file():
        _write_private(path, secrets.token_hex(32))
    return path.read_text(encoding='utf-8').strip().encode('utf-8')


def _b64(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).decode('ascii').rstrip('=')


def _unb64(text: str) -> bytes:
    return base64.urlsafe_b64decode(text + '=' * (-len(text) % 4))


def sign(repo_path: str, claims: Dict[str, Any]) -> str:
    body = _b64(json.dumps(claims, separators=(',', ':')).encode('utf-8'))
    signature = _b64(hmac.new(_secret(repo_path), body.encode('ascii'),
                              hashlib.sha256).digest())
    return f'{body}.{signature}'


def verify(repo_path: str, token: str) -> Dict[str, Any]:
    """A file URL's claims, when its signature holds and it has not expired."""
    try:
        body, signature = token.split('.', 1)
        expected = _b64(hmac.new(_secret(repo_path), body.encode('ascii'),
                                 hashlib.sha256).digest())
        if not hmac.compare_digest(signature, expected):
            raise ValueError('signature')
        claims = json.loads(_unb64(body))
    except (ValueError, TypeError):
        raise SharingError('The file URL is not valid.', 'PERMISSION_DENIED', 403)
    if claims.get('exp', 0) < time.time():
        raise SharingError('The file URL has expired; query the table again.',
                           'PERMISSION_DENIED', 403)
    return claims

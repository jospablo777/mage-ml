"""
The process that runs a pipeline service's Python blocks.

mage-service starts it and keeps it running, so block runs pay no interpreter or import
start-up. Requests come as JSON lines on stdin; each reply is one JSON line on file
descriptor 3. Whatever a block prints goes to stdout and stderr, which the service reads
as that block's log.

A block runs as it does in Mage: its file runs in a new namespace that holds the
decorators, the decorated function gets the upstream outputs in the order of the block's
upstream blocks and, when it takes **kwargs, the run's variables. A returned list or tuple
is several outputs and None is no output; @test functions get the outputs.

Outputs are files in the block's output directory: tables as uncompressed Arrow IPC (the
format Rust blocks read), GeoDataFrames as GeoParquet, other values as JSON, NumPy arrays
as .npy and anything else pickled.

This module imports only the standard library at start; pandas, Polars, pyarrow and NumPy
load when a block's values need them.
"""
import asyncio
import copy
import importlib
import inspect
import io
import json
import logging
import math
import os
import pickle
import sys
import time
import traceback
import types
import zoneinfo
from datetime import date, datetime, timezone
from decimal import Decimal
from inspect import Parameter, signature
from typing import Any, Callable, Dict, List, Optional, Tuple

PROTOCOL_VERSION = 1
DATETIME_KWARGS = ('execution_date', 'interval_start_datetime', 'interval_end_datetime')
BLOCK_TYPES = ('data_loader', 'transformer', 'data_exporter', 'custom')


class BlockError(Exception):
    def __init__(self, phase: str, message: str, details: str = '', block_uuid: str = None):
        super().__init__(message)
        self.phase = phase
        self.details = details
        # In a chain, the block that failed.
        self.block_uuid = block_uuid
        cause = sys.exc_info()[1]
        self.retryable, self.error_types = _retry_facts(cause)
        # The message alone, when the one above has more (the calls of an R block).
        self.error_message = getattr(cause, 'error_message', None)

    def answer(self) -> Dict:
        """The error as the worker's answer has it."""
        answer = dict(phase=self.phase, message=str(self), details=self.details,
                      block_uuid=self.block_uuid)
        if self.error_types:
            answer['types'] = self.error_types
        if self.error_message:
            answer['error_message'] = self.error_message
        if not self.retryable:
            answer['retryable'] = False
        return answer


def _retry_facts(cause: Optional[BaseException]) -> Tuple[bool, List[str]]:
    """
    What decides whether the block is tried again, from the exception a BlockError is raised
    for: whether it says not to (mage_ai.retries.StopRetrying), and the names retry_config's
    never_retry can use for it. As mage_ai.shared.retry does, which a worker's environment
    may not be able to import.
    """
    if cause is None:
        return True, []
    names = list(getattr(cause, 'error_types', None) or [])
    for kind in type(cause).__mro__:
        if kind not in (object, BaseException, Exception, BlockError):
            names += [kind.__name__, f'{kind.__module__}.{kind.__qualname__}']
    stops = getattr(cause, 'retryable', True) is False or isinstance(cause, SyntaxError)
    return not stops, names


# The line a warm worker prints on stdout and stderr after a request that asks for it
# (end_marker): MageML files every line before it under that request's block.
END_MARKER = '\x1emage-end '
# The line a chain prints before each block's output, so the service files the lines
# after it under that block.
BLOCK_MARKER = '\x1emage-block '


# ---- values -------------------------------------------------------------------------


def _json_default(value: Any) -> Any:
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, (set, frozenset, tuple)):
        return list(value)
    if hasattr(value, 'item'):
        return value.item()
    raise TypeError(f'{type(value).__name__} is not JSON serializable')


def _json_safe(value: Any) -> bool:
    """Whether JSON keeps the value: NaN, tuples and non-string keys would change. A value
    nested too deep to check is left to pickle, which keeps it (a dict 2,000 deep failed
    the block with RecursionError, Q0)."""
    try:
        return _json_safe_at(value, 0)
    except RecursionError:
        return False


def _json_safe_at(value: Any, depth: int) -> bool:
    if depth > 500:
        return False
    if value is None or isinstance(value, (bool, str)):
        return True
    if isinstance(value, int):
        return True
    if isinstance(value, float):
        return math.isfinite(value)
    if isinstance(value, list):
        return all(_json_safe_at(item, depth + 1) for item in value)
    if isinstance(value, dict):
        return all(isinstance(k, str) and _json_safe_at(v, depth + 1) for k, v in value.items())
    return False


def _module(name: str):
    return sys.modules.get(name)


# Written in an Arrow file's schema metadata: the positions of the frame's columns that
# held Python lists, which pandas would read back as NumPy arrays.
LIST_COLUMNS_KEY = b'mageml.list_columns'
# A DatetimeIndex's frequency ("D", "h"), which Arrow does not keep.
INDEX_FREQ_KEY = b'mageml.index_freq'
# Object columns of Python ints, which pandas reads back from Arrow as floats beside a
# missing value: 9007199254740993 came back as 9007199254740992.0.
INT_COLUMNS_KEY = b'mageml.int_columns'
# Object columns of times in several zones, sent as ISO text: Arrow keeps one zone per
# column and read every time back in the first one's.
ZONED_COLUMNS_KEY = b'mageml.zoned_columns'
# Zoned columns of pandas Timestamps only, read back as Timestamps (nanoseconds kept).
ZONED_TIMESTAMP_COLUMNS_KEY = b'mageml.zoned_timestamp_columns'
# Object columns of datetime objects in one zone: read back as datetime objects (L-228).
DATETIME_OBJECT_COLUMNS_KEY = b'mageml.datetime_object_columns'
_PLAIN = (bool, int, float, str, type(None))


def _plain_list(item) -> bool:
    """A list Arrow keeps: of plain values or of such lists. The first item stands for the
    rest, so a wide list (an embedding) costs one check; mixed items fail in Arrow."""
    while isinstance(item, list):
        if not item:
            return True
        item = item[0]
    return isinstance(item, _PLAIN)


def _python_objects(frame) -> Tuple[bool, Dict[bytes, List[int]]]:
    """
    Whether an object column holds values Arrow changes (dicts, sets, tuples, UUIDs, lists
    of those, ints beside floats), and by metadata key the positions of the columns Arrow
    keeps when they are marked: lists, ints, times of several zones.
    """
    import numbers
    import uuid

    import pandas as pd

    kinds = (dict, tuple, set, uuid.UUID)
    marked: Dict[bytes, List[int]] = {LIST_COLUMNS_KEY: [], INT_COLUMNS_KEY: [],
                                      ZONED_COLUMNS_KEY: [], ZONED_TIMESTAMP_COLUMNS_KEY: [],
                                      DATETIME_OBJECT_COLUMNS_KEY: []}
    for position, dtype in enumerate(frame.dtypes):
        if not pd.api.types.is_object_dtype(dtype):
            continue
        has_list = False
        present = ints = floats = times = timestamps = dates = 0
        zones = set()
        for item in frame.iloc[:, position].array:
            if isinstance(item, kinds):
                return True, {}
            if isinstance(item, list):
                if not _plain_list(item):
                    return True, {}
                has_list = True
            elif has_list and item is not None:
                # Lists and other values in one column: Arrow would refuse or change them.
                return True, {}
            if item is None or item is pd.NA or (isinstance(item, float) and item != item):
                continue
            present += 1
            if isinstance(item, numbers.Integral) and not isinstance(item, bool):
                ints += 1
            elif isinstance(item, float):
                floats += 1
            elif isinstance(item, datetime):
                # pandas Timestamps too: an object column of times in several zones holds
                # them, and Arrow read them back in the first zone (I-1052).
                times += 1
                timestamps += isinstance(item, pd.Timestamp)
                zones.add(str(item.tzinfo))
            elif isinstance(item, date):
                dates += 1
        if has_list:
            marked[LIST_COLUMNS_KEY].append(position)
        elif ints and floats:
            # Arrow makes the column floats: 1 would come back as 1.0.
            return True, {}
        elif dates and times:
            # Arrow makes the column dates from its first value: a datetime lost its time
            # and zone without an error (L-227).
            return True, {}
        elif present and ints == present:
            marked[INT_COLUMNS_KEY].append(position)
        elif present and times == present and len(zones) > 1:
            # Several zones: Arrow read them back in the first (I-1052). Sent as text, each
            # with its zone's name (L-228).
            marked[ZONED_COLUMNS_KEY].append(position)
            if timestamps == present:
                marked[ZONED_TIMESTAMP_COLUMNS_KEY].append(position)
        elif present and times == present and timestamps < present:
            # datetime objects in one zone (or none) stay an Arrow timestamp column, which
            # other languages' blocks read as times; Python reads them back as datetime
            # objects: as Timestamps, a day after them was 24 hours across a change of
            # daylight saving (L-228).
            marked[DATETIME_OBJECT_COLUMNS_KEY].append(position)
    return False, marked


def _zone_name(tzinfo) -> Optional[str]:
    """A named zone as zoneinfo:America/New_York or pytz:America/New_York; None for a fixed
    offset or no zone, which ISO text keeps."""
    key = getattr(tzinfo, 'key', None)
    if isinstance(key, str):
        return f'zoneinfo:{key}'
    zone = getattr(tzinfo, 'zone', None)
    if isinstance(zone, str) and type(tzinfo).__module__.startswith('pytz'):
        return f'pytz:{zone}'
    return None


def _time_text(value) -> str:
    """A time as ISO text, with its zone's name in brackets (as RFC 9557 does): the offset
    alone lost the zone's changes of daylight saving (L-228)."""
    text = value.isoformat()
    zone = _zone_name(value.tzinfo)
    return f'{text}[{zone}]' if zone else text


def _time_from_text(text: str, parse):
    """_time_text's value back, in its named zone when the text names one."""
    if not text.endswith(']'):
        return parse(text)
    text, zone = text[:-1].split('[', 1)
    value = parse(text)
    kind, key = zone.split(':', 1)
    if kind == 'pytz':
        try:
            import pytz

            tz = pytz.timezone(key)
        except Exception:
            tz = zoneinfo.ZoneInfo(key)
    else:
        tz = zoneinfo.ZoneInfo(key)
    return value.tz_convert(tz) if hasattr(value, 'tz_convert') else value.astimezone(tz)


def _python_lists(value):
    """A list cell as the block returned it: Arrow reads it back as a NumPy array."""
    if value is None:
        return None
    if hasattr(value, 'tolist'):
        value = value.tolist()
    if isinstance(value, list):
        return [_python_lists(item) if hasattr(item, 'tolist') else item for item in value]
    return value


def _pickle_to(value: Any, path: str) -> None:
    """
    Pickles value; objects of a class defined in the block's own file cannot be pickled by
    reference (the block's module is not importable where the output is read), so they go
    with cloudpickle when the worker has it, which stores the class with them (Q0).
    MageML's side, which reads the output, always has cloudpickle.
    """
    try:
        with open(path, 'wb') as file:
            pickle.dump(value, file, protocol=pickle.HIGHEST_PROTOCOL)
    except (pickle.PicklingError, AttributeError, TypeError) as error:
        _same_python_as_the_reader(error)
        cloudpickle = _cloudpickle()
        if cloudpickle is None:
            raise
        with open(path, 'wb') as file:
            cloudpickle.dump(value, file, protocol=pickle.HIGHEST_PROTOCOL)


def _same_python_as_the_reader(error: Exception) -> None:
    """
    cloudpickle stores a class defined in the block's file with its bytecode, which only the
    same Python minor version runs. MageML names its version in MAGE_WORKER_MAGEML_PYTHON:
    a worker on Python 3.12 sent such objects to MageML on 3.14, and MageML's block process
    crashed (a segmentation fault) when it called one of their methods.
    """
    reader = (os.environ.get('MAGE_WORKER_MAGEML_PYTHON') or '').strip()
    mine = f'{sys.version_info.major}.{sys.version_info.minor}'
    if reader and reader != mine:
        raise TypeError(
            f'its values are objects of a class defined in the block\'s file, which can go only '
            f'to the same Python version: this worker runs Python {mine}, MageML runs Python '
            f'{reader}. Define the class in a module both import, or give the worker Python '
            f'{reader}') from error


def _cloudpickle():
    """
    The worker's cloudpickle, or else MageML's, which MageML names in
    MAGE_WORKER_CLOUDPICKLE: only that package is loaded, so no other MageML package
    becomes importable in the worker (Q1: workers without cloudpickle failed on objects of
    a class defined in the block's file).
    """
    try:
        import cloudpickle

        return cloudpickle
    except ImportError:
        pass
    folder = os.environ.get('MAGE_WORKER_CLOUDPICKLE')
    if not folder or not os.path.isfile(os.path.join(folder, '__init__.py')):
        return None
    import importlib.util

    spec = importlib.util.spec_from_file_location(
        'cloudpickle', os.path.join(folder, '__init__.py'), submodule_search_locations=[folder])
    module = importlib.util.module_from_spec(spec)
    sys.modules['cloudpickle'] = module
    try:
        spec.loader.exec_module(module)
    except Exception:
        sys.modules.pop('cloudpickle', None)
        return None
    return module


def write_output(value: Any, directory: str, index: int) -> Dict:
    """Writes one output and returns its record."""
    base = os.path.join(directory, f'output_{index}')
    pl = _module('polars')
    pd = _module('pandas')
    pa = _module('pyarrow')
    np = _module('numpy')
    gpd = _module('geopandas')

    if pl is not None and isinstance(value, pl.LazyFrame):
        path = base + '.arrow'
        try:
            # Streams the plan into the file without holding the result in memory.
            value.sink_ipc(path, compression='uncompressed')
        except Exception:
            # Plans the streaming engine cannot run are collected first.
            value.collect().write_ipc(path, compression='uncompressed')
        return dict(kind='frame', format='ipc', origin='polars', path=path,
                    rows=_ipc_rows(path))
    if pl is not None and isinstance(value, pl.DataFrame):
        path = base + '.arrow'
        value.write_ipc(path, compression='uncompressed')
        return dict(kind='frame', format='ipc', origin='polars', path=path, rows=value.height)
    if gpd is not None and isinstance(value, gpd.GeoDataFrame):
        path = base + '.parquet'
        value.to_parquet(path)
        return dict(kind='frame', format='parquet', origin='geopandas', path=path,
                    rows=len(value))
    if pd is not None and isinstance(value, (pd.DataFrame, pd.Series)):
        import pyarrow as pa_module

        frame = value.to_frame() if isinstance(value, pd.Series) else value
        try:
            changed, marked = _python_objects(frame)
            if changed:
                raise pa_module.ArrowInvalid('object columns that Arrow changes')
            if marked[ZONED_COLUMNS_KEY]:
                frame = frame.copy()
                for position in marked[ZONED_COLUMNS_KEY]:
                    column = frame.iloc[:, position]
                    frame.isetitem(position, column.__class__(
                        [None if v is None or v != v else _time_text(v) for v in column.array],
                        index=column.index, name=column.name, dtype=object,
                    ))
            table = pa_module.Table.from_pandas(frame, preserve_index=None)
            extra = {key: json.dumps(positions).encode()
                     for key, positions in marked.items() if positions}
            # Arrow keeps a DatetimeIndex's values, not its frequency.
            if getattr(frame.index, 'freqstr', None):
                extra[INDEX_FREQ_KEY] = frame.index.freqstr.encode()
            if extra:
                table = table.replace_schema_metadata({**(table.schema.metadata or {}), **extra})
        except (
            pa_module.ArrowInvalid, pa_module.ArrowTypeError, pa_module.ArrowNotImplementedError,
            # Duplicate column names.
            ValueError,
            # Sparse columns ("Sparse pandas data not supported"), which failed the block (Q0).
            TypeError,
        ):
            # Object columns that Arrow cannot hold or would change (UUIDs come back as
            # bytes, dicts gain the keys of other rows) keep the frame as it is in a pickle.
            # Lists of plain values go as Arrow lists: a pickle reads back only with the same
            # pandas, so another worker's pandas could not read them.
            path = base + '.pickle'
            try:
                _pickle_to(value, path)
            except Exception as error:
                raise BlockError(
                    'output',
                    f'The block returned a DataFrame with values that cannot leave its '
                    f'process ({error}). {PICKLE_ALTERNATIVES}.',
                    traceback.format_exc(),
                )
            return dict(kind='pickle', path=path, type=f'{type(value).__module__}.'
                        f'{type(value).__name__}', rows=len(frame))
        path = base + '.arrow'
        _write_ipc(table, path)
        origin = 'pandas_series' if isinstance(value, pd.Series) else 'pandas'
        return dict(kind='frame', format='ipc', origin=origin, path=path, rows=len(frame))
    if pa is not None and isinstance(value, pa.Table):
        path = base + '.arrow'
        _write_ipc(value, path)
        return dict(kind='frame', format='ipc', origin='arrow', path=path, rows=value.num_rows)
    if np is not None and isinstance(value, np.ndarray) and value.dtype != object:
        path = base + '.npy'
        np.save(path, value, allow_pickle=False)
        return dict(kind='numpy', path=path)
    if _json_safe(value):
        path = base + '.json'
        with open(path, 'w', encoding='utf-8') as file:
            json.dump(value, file)
        return dict(kind='json', path=path)
    path = base + '.pickle'
    kind = f'{type(value).__module__}.{type(value).__name__}'
    if inspect.isgenerator(value) or inspect.isasyncgen(value):
        raise BlockError(
            'output',
            f'The block returned a {kind}: a generator runs inside the block\'s process and '
            'cannot leave it. Return list(...) of it instead, or a table.',
        )
    try:
        _pickle_to(value, path)
    except Exception as error:
        raise BlockError(
            'output',
            f'The block returned a {kind}, which cannot leave its process ({error}). '
            f'{PICKLE_ALTERNATIVES}.',
            traceback.format_exc(),
        )
    return dict(kind='pickle', path=path, type=kind)


def _write_ipc(table, path: str) -> None:
    import pyarrow as pa
    import pyarrow.ipc as ipc

    with pa.OSFile(path, 'wb') as sink, ipc.new_file(sink, table.schema) as writer:
        writer.write_table(table)


def _ipc_rows(path: str):
    try:
        import pyarrow as pa
        import pyarrow.ipc as ipc

        with pa.memory_map(path) as source:
            reader = ipc.open_file(source)
            return sum(reader.get_batch(i).num_rows for i in range(reader.num_record_batches))
    except Exception:
        return None


def _to_pandas(table):
    """
    The pandas frame a table was written from. pandas cannot read back some ArrowDtype
    names it writes in the metadata, such as 'list<item: int64>[pyarrow]'; those columns
    are rebuilt as ArrowDtype columns from the Arrow data.
    """
    try:
        return table.to_pandas()
    except (TypeError, ValueError):
        metadata = table.schema.pandas_metadata
        if not metadata:
            raise
    import pandas as pd

    arrow_columns = []
    for column in metadata.get('columns', []):
        if str(column.get('numpy_type', '')).endswith('[pyarrow]'):
            arrow_columns.append((column['name'], column.get('field_name') or column['name']))
            column['numpy_type'] = 'object'
    patched = table.replace_schema_metadata({
        **(table.schema.metadata or {}), b'pandas': json.dumps(metadata).encode(),
    })
    frame = patched.to_pandas()
    for name, field in arrow_columns:
        frame[name] = pd.Series(
            pd.arrays.ArrowExtensionArray(table.column(field)), index=frame.index, name=name,
        )
    return frame


# What an upstream block returns that only Python reads back (I-20): a Python object that is
# not a table, JSON values, a NumPy array or a file goes between processes as a pickle.
PICKLE_ALTERNATIVES = ('Return a table (pandas or Polars), JSON values (dicts, lists, '
                       'numbers, strings) or a file path instead')


def _by_value(path: str) -> bool:
    """Whether a pickle holds a class or function by value: cloudpickle's, which names its
    own module to rebuild them."""
    import mmap

    with open(path, 'rb') as file:
        try:
            with mmap.mmap(file.fileno(), 0, access=mmap.ACCESS_READ) as data:
                return data.find(b'cloudpickle') != -1
        except ValueError:
            # An empty file.
            return False


def _read_pickle(record: Dict) -> Any:
    """A pickled output. It reads back only where the packages that made it are installed
    in compatible versions, such as another Python worker or MageML's own Python."""
    kind = record.get('type') or 'Python object'
    mageml = (os.environ.get('MAGE_WORKER_MAGEML_PYTHON') or '').strip()
    mine = f'{sys.version_info.major}.{sys.version_info.minor}'
    if mageml and mageml != mine and _by_value(record['path']):
        # Only MageML's Python writes a class with its bytecode (_same_python_as_the_reader),
        # which this Python would run: a worker on 3.12 that had cloudpickle loaded 3.14's
        # and died with a segmentation fault.
        raise BlockError(
            'input',
            f'An upstream block returned a {kind} with objects of a class defined in its '
            f'block\'s file. They carry their code, which runs only on Python {mageml}, '
            f'MageML\'s, and this worker runs Python {mine}. Define the class in a module '
            f'both import, or give this worker Python {mageml}.',
        )
    try:
        with open(record['path'], 'rb') as file:
            return pickle.load(file)
    except Exception as error:
        raise BlockError(
            'input',
            f'An upstream block returned a {kind}, which crosses between processes as a '
            f'pickle, and this Python could not read it back ({type(error).__name__}: '
            f'{error}). A pickle reads back only with the packages that wrote it, in '
            f'compatible versions. {PICKLE_ALTERNATIVES}, or run both blocks in one Python '
            'worker.',
            traceback.format_exc(),
        )


def read_input(record: Dict) -> Any:
    """The value one input record stands for, as the upstream block returned it."""
    kind = record.get('kind')
    if kind == 'empty':
        return None
    if kind == 'list':
        return [read_input(item) for item in record.get('items', [])]
    path = record['path']
    if kind == 'json':
        with open(path, encoding='utf-8') as file:
            return json.load(file)
    if kind == 'numpy':
        import numpy as np

        return np.load(path, allow_pickle=False)
    if kind == 'pickle':
        return _read_pickle(record)
    if kind != 'frame':
        raise BlockError('input', f'Unknown input kind {kind!r}.')
    origin = record.get('origin') or 'polars'
    fmt = record.get('format', 'ipc')
    if origin == 'geopandas':
        import geopandas

        return geopandas.read_parquet(path)
    # A table reaches a block in what its Python has: a Python worker may have pandas and
    # not Polars, or the other way round. In workers that run as one, what its own worker
    # has (the request's table_libraries), not what the merged environment holds.
    has = {name: _has_table_library(name) for name in ('pandas', 'polars', 'pyarrow')}
    if origin == 'polars' and has['polars']:
        import polars as pl

        return pl.read_ipc(path) if fmt == 'ipc' else pl.read_parquet(path)
    if not has['pyarrow'] or (origin != 'arrow' and not has['pandas']):
        if has['polars'] and fmt == 'ipc':
            import polars as pl

            _note(f'The upstream block returned a {_ORIGINS.get(origin, origin)} table; this '
                  'Python has no pandas with pyarrow, so it arrives as a Polars DataFrame.')
            frame = pl.read_ipc(path)
            return frame.to_series(0) if origin == 'pandas_series' else frame
        present = _listed([name for name, ok in has.items() if ok])
        raise BlockError(
            'input',
            f'An upstream block returned a {_ORIGINS.get(origin, origin)} table, which reaches '
            'this block as Arrow, and this Python cannot read it: it has '
            f'{present or "none of pandas, pyarrow and polars"}. '
            'Add pandas and pyarrow, or polars, to the dependencies of the Python worker this '
            'block runs in and lock it again.',
        )
    import pyarrow as pa

    if fmt == 'ipc':
        import pyarrow.ipc as ipc

        with pa.memory_map(path) as source:
            table = ipc.open_file(source).read_all()
    else:
        import pyarrow.parquet as pq

        table = pq.read_table(path)
    if origin == 'arrow':
        return table
    if origin == 'polars':
        _note('The upstream block returned a Polars table; this Python has no Polars, so it '
              'arrives as a pandas DataFrame.')
        return table.to_pandas()
    frame = _to_pandas(table)
    lists = json.loads((table.schema.metadata or {}).get(LIST_COLUMNS_KEY) or b'[]')
    for position in lists:
        column = frame.iloc[:, position]
        frame.isetitem(position, column.__class__(
            [_python_lists(item) for item in column.array], index=column.index,
            name=column.name, dtype=object,
        ))
    metadata = table.schema.metadata or {}
    for position in json.loads(metadata.get(INT_COLUMNS_KEY) or b'[]'):
        # From Arrow: pandas has made the ints floats by now.
        column = frame.iloc[:, position]
        frame.isetitem(position, column.__class__(
            table.column(position).to_pylist(), index=column.index, name=column.name,
            dtype=object,
        ))
    timestamp_columns = set(json.loads(metadata.get(ZONED_TIMESTAMP_COLUMNS_KEY) or b'[]'))
    for position in json.loads(metadata.get(ZONED_COLUMNS_KEY) or b'[]'):
        column = frame.iloc[:, position]
        # A Timestamp keeps its nanoseconds; datetime.fromisoformat drops them.
        parse = datetime.fromisoformat
        if position in timestamp_columns:
            import pandas

            parse = pandas.Timestamp
        frame.isetitem(position, column.__class__(
            [None if v is None else _time_from_text(v, parse)
             for v in table.column(position).to_pylist()],
            index=column.index, name=column.name, dtype=object,
        ))
    for position in json.loads(metadata.get(DATETIME_OBJECT_COLUMNS_KEY) or b'[]'):
        column = frame.iloc[:, position]
        # From Arrow's timestamps: nulls are NaT, which equals nothing, itself included.
        frame.isetitem(position, column.__class__(
            [None if v is None or v != v else v.to_pydatetime() for v in column.array],
            index=column.index, name=column.name, dtype=object,
        ))
    freq = metadata.get(INDEX_FREQ_KEY)
    if freq:
        try:
            frame.index.freq = freq.decode()
        except (TypeError, ValueError):
            pass
    if origin == 'pandas_series':
        return frame.iloc[:, 0]
    return frame


_ORIGINS = dict(arrow='Arrow', pandas='pandas', pandas_series='pandas', polars='Polars')


# The table libraries of the block's own worker, when it runs in a merged environment
# (environments/merges.py): a pandas-only worker merged with a Polars one received Polars
# tables, since the merged environment has both. None: what is installed.
_TABLE_LIBRARIES: Optional[set] = None


def _has_table_library(name: str) -> bool:
    if _TABLE_LIBRARIES is not None and name not in _TABLE_LIBRARIES:
        return False
    return _installed(name)


def _installed(name: str) -> bool:
    if name in sys.modules:
        return sys.modules[name] is not None
    import importlib.util

    try:
        return importlib.util.find_spec(name) is not None
    except (ImportError, ValueError):
        return False


def _listed(names: List[str]) -> str:
    if len(names) <= 1:
        return ''.join(names)
    return f'{", ".join(names[:-1])} and {names[-1]}'


def _note(message: str) -> None:
    """A line in the block's log, where people look when a value is not what they expect."""
    print(message, file=sys.stderr, flush=True)


# ---- blocks -------------------------------------------------------------------------


def _decorator(functions: List[Callable]) -> Callable:
    def decorator(function):
        functions.append(function)
        return function

    return decorator


def _load(code: Any, namespace: Dict) -> None:
    """
    Runs a block's code. One that imports its decorators from MageML, without the check for
    the ones it has, gets these all the same.
    """
    module = 'mage_ai.data_preparation.decorators'
    if module in code.co_names:
        try:
            decorators = importlib.import_module(module)
        except ImportError:
            # The block's own import says it, unless the block has it in a try.
            pass
        else:
            return decorators.run(code, namespace)
    exec(code, namespace)


def _accepts_kwargs(function: Callable) -> bool:
    try:
        return any(p.kind == Parameter.VAR_KEYWORD for p in signature(function).parameters.values())
    except (TypeError, ValueError):
        return False


def _call(function: Callable, args: List, kwargs: Dict) -> Any:
    if kwargs and _accepts_kwargs(function):
        result = function(*args, **kwargs)
    else:
        result = function(*args)
    # An async def block returns a coroutine; the worker runs no event loop of its own.
    if asyncio.iscoroutine(result):
        result = asyncio.run(result)
    return result


def _kwargs(request: Dict, block: Dict) -> Dict:
    values = dict(request.get('kwargs') or {})
    for key in DATETIME_KWARGS:
        if isinstance(values.get(key), str):
            try:
                parsed = datetime.fromisoformat(values[key].replace('Z', '+00:00'))
                values[key] = parsed.astimezone(timezone.utc).replace(tzinfo=None)
            except ValueError:
                pass
    values.setdefault('configuration', block.get('configuration') or {})
    values.setdefault('context', {})
    values['block_uuid'] = block['uuid']
    values['logger'] = logging.getLogger(f"mage_service.{block['uuid']}")
    return values


def _mageml_file(name: str, *parts: str):
    """
    A module of MageML's loaded by its path from this file: named workers' environments pin
    their own packages, and MageML may not be importable there (I-19).
    """
    module = sys.modules.get(name)
    if module is None:
        import importlib.util

        path = os.path.join(os.path.dirname(os.path.abspath(__file__)), *parts)
        spec = importlib.util.spec_from_file_location(name, path)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        sys.modules[name] = module
    return module


def _typed_inputs():
    return _mageml_file('mage_worker_typed_inputs', '..', '..', 'shared', 'typed_inputs.py')


def _checkpoints():
    return _mageml_file('mage_worker_checkpoints', 'checkpoints.py')


def _checkpoint(request: Dict, block: Dict):
    """
    The block's checkpoints: in `checkpoint_root`/<block> (the engine's name for the block's
    folder, with / as __), or in memory without a root.
    """
    Checkpoint = _checkpoints().Checkpoint
    root = request.get('checkpoint_root')
    name = block['uuid'].replace('/', '__').replace('\\', '__')
    return Checkpoint(os.path.join(root, name) if root else None, block=block['uuid'])


_R_EXECUTION = None


def _r_execution():
    """
    Mage's R runner (mage_ai/data_preparation/models/block/r/execution.py), loaded as a
    package of its own: importing it through mage_ai.data_preparation.models.block would
    load Mage's Block and every dependency it has.
    """
    global _R_EXECUTION
    if _R_EXECUTION is None:
        import importlib
        import importlib.util
        import types

        spec = importlib.util.find_spec('mage_ai')
        directory = os.path.join(
            os.path.dirname(spec.origin), 'data_preparation', 'models', 'block', 'r',
        )
        package = types.ModuleType('mage_service_r')
        package.__path__ = [directory]
        sys.modules['mage_service_r'] = package
        _R_EXECUTION = importlib.import_module('mage_service_r.execution')
    return _R_EXECUTION


def _run_tests(block: Dict, results: List[Dict]) -> None:
    """Fails the block when a test failed, as Mage does."""
    failed = [t for t in results if not t['passed']]
    if failed:
        for t in failed:
            print(f"FAIL: {t['name']} (block: {block['uuid']}): {t['message']}", flush=True)
        # With each test's message: an assertion's text is what says what went wrong.
        raise BlockError(
            'test',
            f"{len(failed)} of {len(results)} tests failed: "
            + '; '.join(f"{t['name']} ({t['message']})" if t.get('message') else t['name']
                        for t in failed),
        )
    if results:
        print(f'{len(results)}/{len(results)} tests passed.', flush=True)


def _pickled(records: List) -> List[str]:
    """The types of the pickled values among input records, lists included."""
    found = []
    for record in records or []:
        if record.get('kind') == 'list':
            found += _pickled(record.get('items'))
        elif record.get('kind') == 'pickle':
            found.append(record.get('type') or 'Python object')
    return found


def run_r_block(request: Dict, block: Dict, inputs: List) -> Tuple[List, List, float]:
    pickled = _pickled(request.get('inputs'))
    if pickled:
        raise BlockError(
            'input',
            f'An upstream block returned a {pickled[0]}, a Python object R cannot read. '
            f'{PICKLE_ALTERNATIVES}.',
        )
    try:
        execution = _r_execution()
        with open(block['file'], encoding='utf-8') as file:
            code = file.read()
    except Exception as error:
        raise BlockError('load', f'{type(error).__name__}: {error}', traceback.format_exc())
    variables = {
        key: value for key, value in _kwargs(request, block).items() if key != 'logger'
    }
    # The run's checkpoints folder: mageml's checkpoint functions find the block's in it.
    if request.get('checkpoint_root'):
        variables['checkpoint_root'] = request['checkpoint_root']
    started = time.monotonic()
    try:
        run = execution.execute_r_code(
            block['type'],
            code,
            input_vars=inputs,
            global_vars=variables,
            repo_path=os.environ.get('MAGE_REPO_PATH'),
            block_uuid=block['uuid'],
            pipeline_uuid=block.get('pipeline_uuid'),
            environment=_r_environment(block),
        )
    except execution.RBlockError as error:
        raise BlockError('run', str(error))
    except Exception as error:
        # The R environment is missing or broken: the image, not the block.
        raise BlockError('load', f'{type(error).__name__}: {error}', traceback.format_exc())
    seconds = time.monotonic() - started
    tests = _r_tests(run.tests)
    if request.get('run_tests', True):
        _run_tests(block, tests)
    return list(run.outputs), tests, seconds


def _r_environment(block: Dict) -> Optional[str]:
    """The named R environment the export resolved into the block's configuration (ADR-0040);
    None for the default."""
    return (block.get('configuration') or {}).get('r_environment') or None


def _r_tests(tests: List[Dict]) -> List[Dict]:
    return [
        dict(name=str(t.get('name') or 'test'), passed=bool(t.get('passed')),
             message=str(t.get('message') or t.get('name') or 'test'))
        for t in tests
    ]


def run_r_chain(
    request: Dict, blocks: List[Dict], inputs: List, keep: bool = False,
) -> Tuple[List, List, List, Dict]:
    """
    Consecutive R blocks in one R session: R starts and loads its packages once, and
    each block takes the previous block's value in memory.
    """
    try:
        execution = _r_execution()
        steps = []
        for block in blocks:
            with open(block['file'], encoding='utf-8') as file:
                steps.append(dict(block_type=block['type'], code=file.read(),
                                  block_uuid=block['uuid'], keep_output=keep))
    except Exception as error:
        raise BlockError('load', f'{type(error).__name__}: {error}', traceback.format_exc(),
                         block_uuid=blocks[0]['uuid'])
    variables = {
        key: value for key, value in _kwargs(request, blocks[0]).items() if key != 'logger'
    }
    if request.get('checkpoint_root'):
        variables['checkpoint_root'] = request['checkpoint_root']
    try:
        run = execution.execute_r_chain(
            steps,
            input_vars=inputs,
            global_vars=variables,
            repo_path=os.environ.get('MAGE_REPO_PATH'),
            pipeline_uuid=blocks[0].get('pipeline_uuid'),
            environment=_r_environment(blocks[0]),
        )
    except execution.RChainError as error:
        raise BlockError('run', str(error), block_uuid=error.block_uuid)
    except execution.RBlockError as error:
        raise BlockError('run', str(error), block_uuid=blocks[0]['uuid'])
    except Exception as error:
        raise BlockError('load', f'{type(error).__name__}: {error}', traceback.format_exc(),
                         block_uuid=blocks[0]['uuid'])
    # mageml::run_chain stops at a block whose tests fail; that is a RChainError above.
    tests = _r_tests(run.tests)
    seconds = [float(b.get('seconds') or 0) for b in run.blocks]
    return list(run.outputs), tests, seconds, run.kept


def run_sql_block(request: Dict, block: Dict, inputs: List) -> Tuple[List, List, float]:
    from mage_ai.pipeline_services.runtime import sql

    variables = {
        key: value for key, value in _kwargs(request, block).items() if key != 'logger'
    }
    started = time.monotonic()
    try:
        outputs = sql.run(block, inputs, variables, os.environ.get('MAGE_REPO_PATH') or '.')
    except sql.SqlBlockError as error:
        raise BlockError('run', str(error))
    except Exception as error:
        raise BlockError('run', f'{type(error).__name__}: {error}', traceback.format_exc())
    seconds = time.monotonic() - started
    return list(outputs), [], seconds


def _write_outputs(outputs: List, output_dir: str) -> List[Dict]:
    try:
        os.makedirs(output_dir, exist_ok=True)
        return [write_output(value, output_dir, i) for i, value in enumerate(outputs)]
    except Exception as error:
        raise BlockError('output', f'Writing the output failed: {type(error).__name__}: {error}',
                         traceback.format_exc())


def run_block(request: Dict) -> Dict:
    if request.get('chain'):
        return run_chain(request)
    block = request['block']
    output_dir = request['output_dir']
    os.makedirs(output_dir, exist_ok=True)
    inputs = _read_inputs(request)
    if block.get('conditions'):
        skipped = failed_condition(request, block, inputs)
        if skipped or request.get('conditions_only'):
            return dict(outputs=[], tests=[], seconds=0, skipped=skipped)
    with _declared().collected() as declared:
        outputs, tests, seconds = execute_block(request, block, inputs)
    result = dict(outputs=_write_outputs(outputs, output_dir), tests=tests,
                  seconds=round(seconds, 6))
    found = _lineage_datasets(request, block, declared)
    if found:
        result['datasets'] = found
    return result


def _declared():
    return _mageml_file('mage_worker_declared_datasets', '..', '..', 'shared',
                        'declared_datasets.py')


def _lineage_datasets(request: Dict, block: Dict, declared: Dict) -> Dict:
    """
    The datasets a block read and wrote, for its OpenLineage events: the tables of a SQL
    block, and what a Python block declared (mage_ai.lineage).
    """
    if block.get('language') != 'sql':
        return {kind: found for kind, found in declared.items() if found}
    if not os.environ.get('OPENLINEAGE_URL'):
        return {}
    from mage_ai.pipeline_services.runtime import sql

    variables = {k: v for k, v in _kwargs(request, block).items() if k != 'logger'}
    return sql.datasets(block, variables, os.environ.get('MAGE_REPO_PATH') or '.')


def failed_condition(request: Dict, block: Dict, inputs: List) -> Optional[str]:
    """
    Why the block is skipped, or None when every conditional block attached to it returns
    True. As in Mage, each @condition function takes the block's inputs and kwargs, and a
    condition that raises counts as False; its traceback goes to the block's log.
    """
    kwargs = _kwargs(request, block)
    for conditional in block.get('conditions') or []:
        uuid = conditional['uuid']
        functions = []
        namespace = {
            '__name__': f'mage_conditional_{uuid}',
            '__file__': conditional['file'],
            'condition': _decorator(functions),
        }
        try:
            with open(conditional['file'], encoding='utf-8') as file:
                _load(compile(file.read(), conditional['file'], 'exec'), namespace)
            if not functions:
                raise ValueError(f'{conditional["file"]} has no function decorated with '
                                 '@condition')
            for function in functions:
                if not _call(function, list(inputs), kwargs):
                    return f'Condition {uuid} returned False.'
        except Exception as error:
            sys.stderr.write(
                f'Conditional block {uuid} failed, so block {block["uuid"]} is skipped, as '
                f'in Mage:\n{_user_traceback()}'
            )
            return f'Condition {uuid} raised {type(error).__name__}: {error}'
    return None


def _read_inputs(request: Dict) -> List:
    global _TABLE_LIBRARIES
    previous = _TABLE_LIBRARIES
    libraries = request.get('table_libraries')
    _TABLE_LIBRARIES = set(libraries) if libraries is not None else None
    try:
        return [read_input(record) for record in request.get('inputs', [])]
    except BlockError:
        raise
    except Exception as error:
        raise BlockError('input', f'Reading the upstream outputs failed: {error}',
                         traceback.format_exc())
    finally:
        _TABLE_LIBRARIES = previous


def _passes_in_memory(value: Any) -> bool:
    """
    Whether the next block of a chain may take this value from memory: only when the
    file between two blocks run one by one would give it the same value (as Mage's
    fused stages decide). A Polars DataFrame, or a pandas DataFrame without object
    columns, attrs, an object or multi-level index, or labels that are not text.
    """
    pandas = _module('pandas')
    polars = _module('polars')
    if polars is not None and type(value) is polars.DataFrame:
        return True
    if pandas is not None and type(value) is pandas.DataFrame:
        # Here, not at the top: a worker whose blocks use no pandas may have no NumPy.
        import numpy as np

        object_dtype = np.dtype('O')
        if value.attrs or value.index.dtype == object_dtype:
            return False
        if isinstance(value.index, pandas.MultiIndex) or isinstance(
            value.columns, pandas.MultiIndex,
        ):
            return False
        if not all(isinstance(label, str) for label in value.columns):
            return False
        return not any(dtype == object_dtype for dtype in value.dtypes)
    return False


def _as_exchanged(values: List, directory: str) -> List:
    """
    The values the next block of a chain takes: in memory when that gives the same value
    as the file between blocks run one by one, otherwise written and read back, so a
    block gets the same input with or without chains.
    """
    if len(values) == 1 and _passes_in_memory(values[0]):
        return values
    records = _write_outputs(values, directory)
    return [read_input(record) for record in records]


def run_chain(request: Dict) -> Dict:
    """
    Runs consecutive blocks in this worker, each taking the previous block's outputs in
    memory, as Mage's fused stages do; only the last block's outputs are written.
    Consecutive R blocks run in one R session. Each block's tests run on its outputs;
    a failure names its block.
    """
    blocks = request['chain']
    output_dir = request['output_dir']
    os.makedirs(output_dir, exist_ok=True)
    values = _read_inputs(request)
    tests: List[Dict] = []
    timings: List[Dict] = []
    position = 0
    while position < len(blocks):
        block = blocks[position]
        if block.get('language') == 'r':
            end = position
            while end < len(blocks) and blocks[end].get('language') == 'r':
                end += 1
            keep = bool(request.get('keep_outputs'))
            values, block_tests, seconds, kept = run_r_chain(
                request, blocks[position:end], values, keep,
            )
            tests.extend(block_tests)
            for offset, (b, t) in enumerate(zip(blocks[position:end], seconds)):
                timing = dict(block_uuid=b['uuid'], seconds=round(t, 6))
                if offset in kept and position + offset + 1 < len(blocks):
                    timing['outputs'] = _write_outputs(
                        kept[offset], os.path.join(output_dir, 'kept', str(position + offset)),
                    )
                elif (keep and position + offset + 1 < len(blocks)
                      and offset == end - position - 1):
                    # The last block of an R run passes its value on: keep it too.
                    timing['outputs'] = _write_outputs(
                        values, os.path.join(output_dir, 'kept', str(position + offset)),
                    )
                timings.append(timing)
            position = end
            if position < len(blocks):
                values = _as_exchanged(
                    values, os.path.join(output_dir, 'exchange', str(position)),
                )
            continue
        print(f"{BLOCK_MARKER}{block['uuid']}", flush=True)
        try:
            with _declared().collected() as declared:
                values, block_tests, seconds = execute_block(request, block, values)
        except BlockError as error:
            error.block_uuid = error.block_uuid or block['uuid']
            raise
        tests.extend(dict(t, name=f"{block['uuid']}: {t['name']}") for t in block_tests)
        timing = dict(block_uuid=block['uuid'], seconds=round(seconds, 6))
        found = _lineage_datasets(request, block, declared)
        if found:
            timing['datasets'] = found
        if request.get('keep_outputs') and position + 1 < len(blocks):
            # Every block's outputs, for debugging (MAGE_SERVICE_KEEP_OUTPUTS=on).
            timing['outputs'] = _write_outputs(
                values, os.path.join(output_dir, 'kept', str(position)),
            )
        timings.append(timing)
        position += 1
        if position < len(blocks):
            values = _as_exchanged(values, os.path.join(output_dir, 'exchange', str(position)))
    return dict(outputs=_write_outputs(values, output_dir), tests=tests, blocks=timings,
                seconds=round(sum(t['seconds'] for t in timings), 6))


def _integration_transform(request: Dict) -> Dict:
    """
    A data integration pipeline's transformer over one stream's Singer lines, as MageML's
    server runs it (mage_integrations.transformers.records, one implementation): the
    service passes the source's output file, which is transformed in place before the
    destination reads it.
    """
    block = request['block']
    try:
        from mage_integrations.transformers.records import transform_file
    except ImportError as error:
        raise BlockError('load', f'The transformer needs mage_integrations and pandas: {error}')
    functions, tests = [], []
    namespace = {
        '__name__': f"mage_block_{block['uuid']}",
        '__file__': block['file'],
        'transformer': _decorator(functions),
        'test': _decorator(tests),
    }
    try:
        with open(block['file'], encoding='utf-8') as file:
            code = compile(file.read(), block['file'], 'exec')
        _load(code, namespace)
    except Exception as error:
        raise BlockError('load', f'{type(error).__name__}: {error}', traceback.format_exc())
    kwargs = _kwargs(request, block)
    kwargs.update(index=0, query={}, stream=request['stream'])

    def call(frame):
        if not functions:
            return None
        return _call(functions[0], [frame], kwargs)

    try:
        read, written = transform_file(
            request['path'], call, int(request.get('per_call') or 10_000),
            request.get('catalog_properties') or {}, request['stream'], _note,
        )
    except Exception as error:
        raise BlockError('run', f'{type(error).__name__}: {error}', _user_traceback())
    _note(f"Transformed {read} total records for stream {request['stream']} into {written} "
          f"records, {request.get('per_call') or 10_000} records per call.")
    return dict(records_read=read, records_written=written)


def execute_block(request: Dict, block: Dict, inputs: List) -> Tuple[List, List, float]:
    """Runs one block on its inputs; returns its outputs, test results and time."""
    # What an audit record of a prediction in this block names (models.predict). A worker
    # without MageML's Python (blocks that need only the standard library) has no predict.
    try:
        from mage_ai.pipeline_services import models
    except ImportError:
        models = None
    if models is not None:
        kwargs = request.get('kwargs') or {}
        models.set_decision_context(
            pipeline=block.get('pipeline_uuid') or kwargs.get('pipeline_uuid'),
            block=block['uuid'], block_sha256=block.get('sha256'),
            run_id=kwargs.get('pipeline_run_id'),
        )
    block_type = block['type']
    if block_type not in BLOCK_TYPES:
        raise BlockError('load', f'{block_type} blocks are not supported by pipeline services.')
    if block.get('language') == 'r':
        return run_r_block(request, block, inputs)
    if block.get('language') == 'sql':
        return run_sql_block(request, block, inputs)

    functions, tests, preprocessors = [], [], []
    namespace = {
        '__name__': f"mage_block_{block['uuid']}",
        '__file__': block['file'],
        block_type: _decorator(functions),
        'test': _decorator(tests),
        'preprocesser': _decorator(preprocessors),
    }
    try:
        with open(block['file'], encoding='utf-8') as file:
            code = compile(file.read(), block['file'], 'exec')
        _load(code, namespace)
    except Exception as error:
        raise BlockError('load', f'{type(error).__name__}: {error}', traceback.format_exc())

    if not functions:
        error = BlockError(
            'load',
            f"Block {block['uuid']} has no function decorated with @{block_type}.",
        )
        # Another attempt would run the same code.
        error.retryable = False
        raise error
    kwargs = _kwargs(request, block)
    # Progress kept across the attempts of this block run (checkpoints.py).
    kwargs['checkpoint'] = _checkpoint(request, block)

    started = time.monotonic()
    try:
        for preprocessor in preprocessors:
            _call(preprocessor, inputs, kwargs)
        typed = _typed_inputs()
        if _accepts_kwargs(functions[0]):
            typed.check_names(functions[0], inputs, kwargs)
        result = _call(functions[0], *typed.as_hinted(functions[0], inputs, kwargs))
    except Exception as error:
        raise BlockError('run', f'{type(error).__name__}: {error}', _user_traceback())
    seconds = time.monotonic() - started

    if result is None:
        outputs = []
    elif isinstance(result, tuple):
        outputs = list(result)
    elif isinstance(result, list):
        outputs = result
    else:
        outputs = [result]

    test_results = []
    if request.get('run_tests', True):
        test_results = _test_results(tests, outputs, kwargs)
        _run_tests(block, test_results)
    return outputs, test_results, seconds


def _test_results(tests: List[Callable], outputs: List, kwargs: Dict) -> List[Dict]:
    """Each @test function called on the block's outputs."""
    results = []
    for test in tests:
        name = getattr(test, '__name__', 'test')
        try:
            if _accepts_kwargs(test):
                _typed_inputs().check_names(test, outputs, kwargs)
            _call(test, list(outputs), kwargs)
            results.append(dict(name=name, passed=True))
        except AssertionError as error:
            results.append(dict(name=name, passed=False, message=str(error) or name))
        except Exception as error:
            raise BlockError('test', f'{name}: {type(error).__name__}: {error}',
                             _user_traceback())
    return results


def _user_traceback() -> str:
    """The traceback without this module's frames, so it starts at the block's code."""
    kind, value, tb = sys.exc_info()
    frames = traceback.extract_tb(tb)
    kept = [f for f in frames if f.filename != __file__]
    lines = ['Traceback (most recent call last):\n'] + traceback.format_list(kept)
    lines += traceback.format_exception_only(kind, value)
    return ''.join(lines)


# ---- streams ------------------------------------------------------------------------

# A stream's blocks are compiled once per worker: their top-level code, such as loading a
# model, runs once instead of for every batch. A changed file (another sha256) replaces its
# entry, so a worker the editor keeps through many edits holds one function per file.
_STREAM_FUNCTIONS: Dict[str, Tuple[str, Callable]] = {}
# The same files' @test functions, for runs on samples (`run_tests` in the request).
_STREAM_TESTS: Dict[str, List[Callable]] = {}


def _stream_function(block: Dict) -> Callable:
    digest = block.get('sha256') or ''
    cached = _STREAM_FUNCTIONS.get(block['file'])
    if cached is not None and cached[0] == digest:
        return cached[1]
    functions: List[Callable] = []
    tests: List[Callable] = []
    namespace = {
        '__name__': f"mage_block_{block['uuid']}",
        '__file__': block['file'],
        'transformer': _decorator(functions),
        'test': _decorator(tests),
        'preprocesser': _decorator([]),
    }
    try:
        with open(block['file'], encoding='utf-8') as file:
            _load(compile(file.read(), block['file'], 'exec'), namespace)
    except Exception as error:
        raise BlockError('load', f'{type(error).__name__}: {error}', traceback.format_exc(),
                         block_uuid=block['uuid'])
    if not functions:
        raise BlockError('load', f"Block {block['uuid']} has no function decorated with "
                         '@transformer.', block_uuid=block['uuid'])
    _STREAM_FUNCTIONS[block['file']] = (digest, functions[0])
    _STREAM_TESTS[block['file']] = tests
    return functions[0]


def _input_kind(function: Callable) -> str:
    """
    What the block takes as its messages, by the annotation of its first parameter: a Polars
    or pandas DataFrame (`polars`, `pandas`), or Mage's list of messages (`messages`).
    """
    try:
        parameters = list(signature(function).parameters.values())
    except (TypeError, ValueError):
        return 'messages'
    if not parameters or parameters[0].annotation is Parameter.empty:
        return 'messages'
    annotation = parameters[0].annotation
    if isinstance(annotation, str):
        name = annotation.replace(' ', '')
        return {'pl.DataFrame': 'polars', 'polars.DataFrame': 'polars',
                'pd.DataFrame': 'pandas', 'pandas.DataFrame': 'pandas'}.get(name, 'messages')
    module = getattr(annotation, '__module__', '') or ''
    if getattr(annotation, '__name__', '') == 'DataFrame':
        if module.startswith('polars'):
            return 'polars'
        if module.startswith('pandas'):
            return 'pandas'
    return 'messages'


def _is_polars(value: Any) -> bool:
    return type(value).__module__.startswith('polars') and hasattr(value, 'write_json')


def _as_input(value: Any, kind: str, block_uuid: str) -> Any:
    """The messages as the block takes them: a list, or a Polars or pandas DataFrame."""
    if kind == 'messages':
        if _is_polars(value):
            return value.to_dicts()
        if hasattr(value, 'to_dict') and hasattr(value, 'columns'):
            return value.to_dict('records')
        return value
    if isinstance(value, list):
        if any(not isinstance(m, dict) for m in value):
            raise BlockError('run', f'Block {block_uuid} takes a DataFrame, one row per '
                             'message; its messages must be JSON objects.',
                             block_uuid=block_uuid)
        if kind == 'pandas':
            import pandas as pd

            return pd.DataFrame(value)
        import polars as pl

        return pl.DataFrame(value) if value else pl.DataFrame()
    if kind == 'pandas' and _is_polars(value):
        return value.to_pandas()
    if kind == 'polars' and not _is_polars(value):
        import polars as pl

        return pl.from_pandas(value)
    return value


def _as_list(value: Any) -> List:
    return _as_input(value, 'messages', '')


def _check_finite(value: Any, block_uuid: str, path: str = 'messages') -> None:
    """
    Messages travel as JSON, which has no NaN or infinity. They used to become null without a
    word; the block now fails with the field, so the user decides (None, a string, a filter).
    Called once json.dumps refused a block's messages, to name the field.
    """
    if isinstance(value, float) and not math.isfinite(value):
        raise BlockError('run', f'Block {block_uuid} returned {value} at {path}; stream messages '
                         'are JSON, which has no NaN or infinity. Return None or a string.',
                         block_uuid=block_uuid)
    if isinstance(value, dict):
        for key, item in value.items():
            _check_finite(item, block_uuid, f'{path}.{key}')
    elif isinstance(value, (list, tuple)):
        for index, item in enumerate(value):
            _check_finite(item, block_uuid, f'{path}[{index}]')


def _stream_messages(value: Any, block_uuid: str) -> Any:
    """
    A stream transformer returns a list of messages, a DataFrame, one message or None. A
    Polars DataFrame stays one: the next block can take it as it is, and Polars writes it.
    """
    if value is None:
        return []
    if isinstance(value, list):
        return value
    if isinstance(value, dict):
        return [value]
    if _is_polars(value):
        return value
    if hasattr(value, 'to_dict') and hasattr(value, 'columns'):  # pandas
        return value.to_dict('records')
    raise BlockError('run', f'Block {block_uuid} returned {type(value).__name__}; a stream '
                     'transformer returns a list of messages or a DataFrame.',
                     block_uuid=block_uuid)


def _copied(value: Any) -> Any:
    """A copy of a state value: JSON values without copy.deepcopy's bookkeeping."""
    kind = type(value)
    if kind is dict:
        return {key: _copied(item) for key, item in value.items()}
    if kind is list:
        return [_copied(item) for item in value]
    if value is None or kind in (str, int, float, bool):
        return value
    return copy.deepcopy(value)


class KeyedValues(dict):
    """
    A block's keyed state or timers in a batch: the values of the batch's keys, by the key
    as text.

    A value is copied when the block first reads it, so a block that changes one in place
    changes its own attempt at the batch and no other. Splitting a batch to find a bad
    message made 22 copies of the state of every key of the batch, and took most of its time.

    Keys are the engine's: text as it is, any other value as its JSON. So `5` is the key
    `'5'`, and `None` the key `'null'`, which messages without the field share: a value a
    block stored under either was not found in the next batch.
    """

    def __init__(self, values: Any = ()):
        super().__init__(values)
        # The keys whose value is this attempt's own: read before, or stored.
        self._own = set()

    def attempt(self) -> 'KeyedValues':
        """The same values for another attempt, which copies what it reads."""
        return KeyedValues(dict.items(self))

    def changes(self, before: Dict) -> Dict:
        """What differs from `before`: new values, and None for the keys removed."""
        changed = {key: value for key, value in dict.items(self)
                   if key not in before
                   or (before[key] is not value and before[key] != value)}
        changed.update({key: None for key in before if not dict.__contains__(self, key)})
        return changed

    @staticmethod
    def _key(key: Any) -> Any:
        if isinstance(key, str):
            return key
        return json.dumps(key, default=_json_default, separators=(',', ':'))

    def _read(self, key: str) -> Any:
        value = dict.__getitem__(self, key)
        if key not in self._own:
            value = _copied(value)
            dict.__setitem__(self, key, value)
            self._own.add(key)
        return value

    def _read_all(self) -> None:
        for key in list(dict.keys(self)):
            self._read(key)

    def __getitem__(self, key):
        return self._read(self._key(key))

    def __setitem__(self, key, value):
        key = self._key(key)
        dict.__setitem__(self, key, value)
        self._own.add(key)

    def __delitem__(self, key):
        dict.__delitem__(self, self._key(key))

    def __contains__(self, key):
        return dict.__contains__(self, self._key(key))

    def __iter__(self):
        # Defined here so that dict(state) and {**state} read the values through
        # __getitem__: of a dict that keeps its own __iter__ they take them as stored.
        return dict.__iter__(self)

    def get(self, key, default=None):
        key = self._key(key)
        return self._read(key) if dict.__contains__(self, key) else default

    def setdefault(self, key, default=None):
        if key not in self:
            self[key] = default
        return self[key]

    def pop(self, key, *default):
        key = self._key(key)
        if dict.__contains__(self, key):
            self._read(key)
        return dict.pop(self, key, *default)

    def popitem(self):
        key, value = dict.popitem(self)
        return key, value if key in self._own else _copied(value)

    def update(self, *others, **values):
        for key, value in dict(*others, **values).items():
            self[key] = value

    def items(self):
        self._read_all()
        return dict.items(self)

    def values(self):
        self._read_all()
        return dict.values(self)

    def copy(self) -> Dict:
        return dict(self.items())

    def __copy__(self) -> Dict:
        return self.copy()

    def __deepcopy__(self, memo) -> Dict:
        return {key: copy.deepcopy(value, memo) for key, value in dict.items(self)}

    def __reduce__(self):
        return dict, (self.copy(),)

    def __or__(self, other):
        return {**self.copy(), **other}

    def __ror__(self, other):
        return {**other, **self.copy()}

    def __ior__(self, other):
        self.update(other)
        return self


def _attempt(state: Dict) -> Dict:
    """Every block's state and timers for another attempt at a batch."""
    return {key: values.attempt() for key, values in state.items()}


def run_stream_batch(request: Dict) -> Dict:
    """Runs a stream's blocks on one batch (see _stream_batch), with messages as lists."""
    result = _stream_batch(request)
    return dict(result, messages=_as_list(result['messages']),
                outputs={uuid: _as_list(o) for uuid, o in result['outputs'].items()})


def _stream_batch(request: Dict) -> Dict:
    """
    Runs a stream's blocks on one batch. With `isolate` (the stream has a dead-letter sink),
    a batch that fails is split in halves until the messages that fail on their own are found:
    the others' outputs come back with `failures`, each failing message's row and error. A
    block that fails to load, or every message failing, is a failure of the batch, never
    dead letters: a code or infrastructure problem must not empty the stream into them. A
    block can see a message more than once while its batch is split.
    """
    if request.get('messages_file'):
        request = dict(request, messages=_read_messages_file(request))
    if request.get('message_shape') == 'rabbitmq':
        request = dict(request, messages=[_rabbitmq_payload(m) for m in request['messages']])
    elif request.get('message_shape') == 'event_hub':
        # Mage's Azure Event Hubs source hands blocks each body as text, under `data`.
        request = dict(request, messages=[dict(data=m) for m in request['messages']])
    elif request.get('message_shape') == 'raw':
        # Mage's RAW_VALUE: each message's bytes, sent as base64.
        import base64

        request = dict(request, messages=[base64.b64decode(m) for m in request['messages']])
    # Keyed state, per block: the values and timers of the batch's keys, which the blocks
    # change in place, keyed ('state', block) and ('timers', block). Only what changed goes
    # back. A message that fails leaves them as they were.
    original = {}
    for block_uuid, values in (request.get('state') or {}).items():
        original[('state', block_uuid)] = values
        original[('timers', block_uuid)] = (request.get('timers') or {}).get(block_uuid) or {}
    state = {key: KeyedValues(values) for key, values in original.items()}
    messages = request['messages']
    # Timers that fired run first, on their own, so each fires once even when a failing
    # batch is split to find the messages that fail.
    fired_result = None
    if any((request.get('fired') or {}).values()):
        fired_result = _run_stream_chain(request, [], state, fired=True)
        if not messages:
            # A timer batch (an idle partition's due timers): no messages to run.
            return _with_state_updates(fired_result, original, state)
    if not request.get('isolate'):
        result = _run_stream_chain(request, messages, state)
        return _with_state_updates(_after_fired(fired_result, result), original, state)
    attempt = _attempt(state)
    try:
        result = _run_stream_chain(request, messages, attempt)
        return _with_state_updates(_after_fired(fired_result, result), original, attempt)
    except BlockError as error:
        if error.phase != 'run' or len(messages) <= 1:
            raise
        outputs, failures = _isolate(request, messages, 0, state)
        if len(failures) == len(messages):
            raise
        last = request['chain'][-1]['uuid'] if request['chain'] else None
        return _with_state_updates(_after_fired(fired_result, dict(
            outputs=outputs,
            messages=outputs.get(last, []) if last else messages,
            blocks=[],
            failures=failures,
            outputs_json={uuid: _messages_json(o, uuid) for uuid, o in outputs.items()},
        )), original, state)


def _after_fired(fired: Optional[Dict], result: Dict) -> Dict:
    """The batch's result with the messages its fired timers sent before it."""
    if not fired:
        return result
    outputs = {uuid: _as_list(fired['outputs'].get(uuid, []))
               + _as_list(result['outputs'].get(uuid, []))
               for uuid in dict.fromkeys([*fired['outputs'], *result['outputs']])}
    return dict(
        result,
        outputs=outputs,
        messages=_as_list(fired['messages']) + _as_list(result['messages']),
        blocks=fired['blocks'] + result['blocks'],
        outputs_json={uuid: _messages_json(o, uuid) for uuid, o in outputs.items()},
    )


def _with_state_updates(result: Dict, original: Dict, state: Dict) -> Dict:
    """
    The result with each block's changed keys and timers (a removed one as null). A timer is
    a time in milliseconds.
    """
    if not original:
        return result
    updates = dict(state=dict(), timers=dict())
    for (kind, block_uuid), values in state.items():
        changed = values.changes(original.get((kind, block_uuid)) or {})
        if not changed:
            continue
        if kind == 'timers':
            for key, value in changed.items():
                if value is not None and (isinstance(value, bool)
                                          or not isinstance(value, (int, float))):
                    raise BlockError('run', f'Block {block_uuid} set the timer of {key} to '
                                     f'{value!r}; a timer is a time in milliseconds.',
                                     block_uuid=block_uuid)
            changed = {key: None if value is None else int(value)
                       for key, value in changed.items()}
        else:
            try:
                json.dumps(changed, allow_nan=False, default=_json_default)
            except (TypeError, ValueError) as error:
                raise BlockError('run', f'Block {block_uuid} kept state that is not JSON: '
                                 f'{error}.', block_uuid=block_uuid)
        updates[kind][block_uuid] = changed
    return dict(result, state_updates=updates['state'], timer_updates=updates['timers'])


def _read_messages_file(request: Dict) -> Any:
    """
    The batch's messages from the JSON lines file the engine wrote for blocks that take a
    DataFrame: Polars reads it in one pass, with no Python object per message. A file Polars
    cannot read as a table (a message that is not an object) is read message by message, so
    the block's error names it.
    """
    with open(request['messages_file'], 'rb') as file:
        data = file.read()
    if not request.get('count'):
        return []
    try:
        import polars as pl

        return pl.read_ndjson(io.BytesIO(data))
    except Exception:
        messages = []
        for line in data.splitlines():
            try:
                messages.append(json.loads(line))
            except ValueError:
                messages.append(line.decode('utf-8', errors='replace'))
        return messages


def _rabbitmq_payload(message: Dict):
    """
    A RabbitMQ delivery as Mage's RabbitMQ source hands it to blocks: Payload(method,
    properties, body), body the message's bytes, so blocks written for Mage run unchanged.
    """
    import base64
    from collections import namedtuple
    from types import SimpleNamespace

    payload = namedtuple('Payload', ['method', 'properties', 'body'])
    if 'body_base64' in message:
        body = base64.b64decode(message['body_base64'])
    else:
        body = (message.get('body') or '').encode('utf-8')
    method = SimpleNamespace(
        delivery_tag=message.get('delivery_tag'),
        routing_key=message.get('routing_key'),
        exchange='',
        redelivered=False,
    )
    properties = SimpleNamespace(
        headers=message.get('headers') or {},
        content_type=None,
        message_id=None,
    )
    return payload(method, properties, body)


def _isolate(request: Dict, messages: List, offset: int,
             state: Optional[Dict] = None) -> Tuple[Dict[str, List], List[Dict]]:
    """
    The outputs of the messages that run, and the rows of those that fail on their own.
    State changes are kept for the messages that ran: each attempt works on a copy.
    """
    state = {} if state is None else state
    attempt = _attempt(state)
    try:
        outputs = _run_stream_chain(request, messages, attempt)['outputs']
        state.clear()
        state.update(attempt)
        return outputs, []
    except BlockError as error:
        if error.phase != 'run':
            raise
        if len(messages) == 1:
            return {}, [dict(row=offset, block_uuid=error.block_uuid,
                             message=str(error), details=error.details)]
        middle = len(messages) // 2
        left, left_failures = _isolate(request, messages[:middle], offset, state)
        right, right_failures = _isolate(request, messages[middle:], offset + middle, state)
        outputs = {uuid: _as_list(left.get(uuid, [])) + _as_list(right.get(uuid, []))
                   for uuid in dict.fromkeys([*left, *right])}
        return outputs, left_failures + right_failures


def _broadcast(request: Dict) -> types.MappingProxyType:
    """
    The stream's broadcast values the batch runs with, by name, read-only: one mapping for
    every block of the batch, made from the request, so a block that changes a value inside
    one changes it for no later batch. Empty when the stream has none.
    """
    view = request.get('_broadcast_view')
    if view is None:
        view = types.MappingProxyType(dict(request.get('broadcast') or {}))
        request['_broadcast_view'] = view
    return view


def _run_stream_chain(request: Dict, messages: List, state: Optional[Dict] = None,
                      fired: bool = False) -> Dict:
    """
    Runs a stream's blocks on one batch of messages, as Mage's streaming transformers do:
    each gets the list of messages of the block before it (the source's for a block without
    an upstream) and returns a list. Streams branch, so the blocks come in topological order
    with their `upstream`, and `outputs` names the blocks whose messages the sinks write.
    """
    blocks = request['chain']
    results: Dict[str, List] = {}
    timings = []
    # Blocks without any `upstream` key form one chain, each after the one before.
    linear = not any('upstream' in b for b in blocks)
    for position, block in enumerate(blocks):
        if linear:
            upstream = [blocks[position - 1]['uuid']] if position else []
        else:
            upstream = block.get('upstream') or []
        if len(upstream) > 1:
            raise BlockError('load', f"Block {block['uuid']} reads {len(upstream)} blocks; a "
                             'stream block reads one.', block_uuid=block['uuid'])
        block_messages = results.get(upstream[0], []) if upstream else messages
        has_fired = fired and bool((request.get('fired') or {}).get(block['uuid']))
        if (upstream or fired) and not len(block_messages) and not has_fired:
            # The block before it kept nothing of this batch; in the timers pass, the block
            # has no timers that fired either.
            results[block['uuid']] = []
            continue
        function = _stream_function(block)
        kwargs = _kwargs(request, block)
        kwargs['broadcast'] = _broadcast(request)
        if state is not None and ('state', block['uuid']) in state:
            # The block's keyed state: the values and timers of this batch's keys, to read
            # and change, the keys whose timers fired, and the time timers follow.
            kwargs['state'] = state[('state', block['uuid'])]
            kwargs['timers'] = state[('timers', block['uuid'])]
            kwargs['fired'] = dict((request.get('fired') or {}).get(block['uuid']) or {}) \
                if fired else {}
            kwargs['watermark'] = request.get('watermark')
        print(f"{BLOCK_MARKER}{block['uuid']}", flush=True)
        started = time.monotonic()
        block_messages = _as_input(block_messages, _input_kind(function), block['uuid'])
        try:
            result = _call(function, [block_messages], kwargs)
        except Exception as error:
            raise BlockError('run', f'{type(error).__name__}: {error}', _user_traceback(),
                             block_uuid=block['uuid'])
        results[block['uuid']] = _stream_messages(result, block['uuid'])
        if request.get('run_tests') and not fired:
            # On samples only: in a running stream they would cost time on every batch.
            try:
                _run_tests(block, _test_results(_STREAM_TESTS.get(block['file'], []),
                                                [result], kwargs))
            except BlockError as error:
                error.block_uuid = block['uuid']
                raise
        timings.append(dict(block_uuid=block['uuid'],
                            seconds=round(time.monotonic() - started, 6),
                            messages_in=len(block_messages),
                            messages_out=len(results[block['uuid']])))
    last = blocks[-1]['uuid'] if blocks else None
    wanted = request.get('outputs') or ([last] if last else [])
    outputs = {uuid: results.get(uuid, []) for uuid in wanted}
    return dict(
        outputs=outputs,
        messages=results.get(last, []) if last else messages,
        blocks=timings,
        # The outputs as JSON, made once: the reply reuses it. Only what leaves the worker
        # must be JSON; messages passed between blocks in the worker may hold anything.
        outputs_json={uuid: _messages_json(output, uuid) for uuid, output in outputs.items()},
    )


def _frame_json(frame, block_uuid: str) -> str:
    """A Polars DataFrame's rows as a JSON array; NaN, which Polars writes as null, is refused."""
    import polars as pl

    floats = [name for name, dtype in frame.schema.items() if dtype.is_float()]
    if floats:
        nan = frame.select(pl.col(floats).is_nan().any())
        for name in floats:
            if nan[name][0]:
                row = frame.with_row_index('__row').filter(pl.col(name).is_nan())['__row'][0]
                raise BlockError('run', f'Block {block_uuid} returned NaN at messages[{row}].'
                                 f'{name}; stream messages are JSON, which has no NaN or '
                                 'infinity. Return None or a string.', block_uuid=block_uuid)
    for name, dtype in frame.schema.items():
        if dtype.is_float() and frame[name].is_infinite().any():
            raise BlockError('run', f'Block {block_uuid} returned infinity in {name}; stream '
                             'messages are JSON, which has no NaN or infinity.',
                             block_uuid=block_uuid)
    return frame.write_json() if frame.height else '[]'


def _messages_json(messages: Any, block_uuid: str) -> str:
    if _is_polars(messages):
        return _frame_json(messages, block_uuid)
    try:
        return json.dumps(messages, allow_nan=False, default=_json_default)
    except (TypeError, ValueError) as error:
        _check_finite(messages, block_uuid)
        raise BlockError('run', f'Block {block_uuid} returned messages that are not JSON: '
                         f'{error}.', block_uuid=block_uuid)


# ---- protocol -----------------------------------------------------------------------


def _reply(channel, message: Dict) -> None:
    channel.write(_reply_line(message) + '\n')
    channel.flush()


def _reply_line(message: Dict) -> str:
    """
    A stream batch's reply holds its outputs as the JSON made when they were checked, not
    serialized again; `messages` (the last block's, for callers in this process) is left out.
    """
    outputs = message.pop('outputs_json', None)
    if outputs is None:
        return json.dumps(message, default=_json_default)
    message.pop('messages', None)
    message.pop('outputs', None)
    head = json.dumps(message, default=_json_default)
    body = ','.join(f'{json.dumps(uuid)}:{text}' for uuid, text in outputs.items())
    return f'{head[:-1]},"outputs":{{{body}}}}}'



def _rss_bytes() -> Optional[int]:
    """The worker's resident memory now (Linux), or its peak where only that is known."""
    try:
        with open('/proc/self/statm', encoding='utf-8') as file:
            return int(file.read().split()[1]) * os.sysconf('SC_PAGE_SIZE')
    except (OSError, ValueError, IndexError):
        pass
    try:
        import resource

        peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        # Bytes on macOS, kilobytes on other systems.
        return peak if sys.platform == 'darwin' else peak * 1024
    except (ImportError, OSError):
        return None


def _protocol_fd(variable: str, default: Optional[int]) -> Optional[int]:
    """A protocol descriptor, made non-inheritable so programs a block starts cannot use it."""
    value = os.environ.get(variable)
    fd = int(value) if value else default
    if fd is not None:
        os.set_inheritable(fd, False)
    return fd


# The project's own modules a warm process imported, with each file's (mtime_ns, size).
_project_files: Dict[str, Tuple[int, int]] = {}


def _forget_changed_project_modules() -> None:
    """
    A warm process (MageML's, end_marker) keeps the modules it imported; a fresh one reads
    the project's files as they are now. When one of the project's own files changed or is
    gone, every module of the project is imported again by the next block that needs it:
    all of them, since one keeps the names it took from another.
    """
    import importlib

    changed = False
    for path, seen in list(_project_files.items()):
        try:
            stat = os.stat(path)
            changed = changed or (stat.st_mtime_ns, stat.st_size) != seen
        except OSError:
            changed = True
    if changed:
        for name, _ in _project_modules():
            sys.modules.pop(name, None)
        _project_files.clear()
        importlib.invalidate_caches()


def _remember_project_modules() -> None:
    """After a request: the project's modules it imported, as their files are now."""
    for _, path in _project_modules():
        if path not in _project_files:
            try:
                stat = os.stat(path)
                _project_files[path] = (stat.st_mtime_ns, stat.st_size)
            except OSError:
                pass


# Each module's file when it is one of the project's, None when not, by module name: a
# request then looks only at the modules imported since the last one (10 ms to 0.1).
_classified: Dict[str, Optional[str]] = {}


def _project_modules() -> List[Tuple[str, str]]:
    root = os.path.realpath(os.environ.get('MAGE_REPO_PATH') or os.getcwd())
    parent = os.path.dirname(root) + os.sep
    owned = []
    for name, module in list(sys.modules.items()):
        if name not in _classified:
            path = getattr(module, '__file__', None)
            path = os.path.realpath(path) if path else None
            # The project's files (imported as <project>.utils or utils), not installed
            # packages.
            mine = bool(path) and path.startswith(parent) and 'site-packages' not in path and (
                path.startswith(root + os.sep) or name.split('.')[0] == os.path.basename(root))
            _classified[name] = path if mine else None
        if _classified[name]:
            owned.append((name, _classified[name]))
    return owned


# ---- stream sinks ---------------------------------------------------------------------
# A stream sink the engine has no connector for runs as MageML's own sink class: made once
# per worker (its connection kept) and given each batch the engine hands it.

_STREAM_SINKS: Dict[str, Any] = {}


def _stream_sink(request: Dict) -> Dict:
    """
    Writes a batch with MageML's sink of the request: `sink` (its settings, YAML sinks) or
    `file` (the code of a sink written in Python), for the block `block`.
    """
    sink_config = request.get('sink')
    file = request.get('file')
    key = json.dumps(dict(block=request.get('block'), sink=sink_config, file=file),
                     sort_keys=True, default=str)
    sink = _STREAM_SINKS.get(key)
    if sink is None:
        from mage_ai.streaming.sinks.sink_factory import SinkFactory

        try:
            if file:
                with open(file, encoding='utf-8') as code:
                    sink = SinkFactory.get_python_sink(code.read())
            else:
                buffer = os.path.join(os.environ.get('MAGE_SERVICE_DATA') or os.getcwd(),
                                      'sink-buffers', str(request.get('block') or 'sink'))
                sink = SinkFactory.get_sink(dict(sink_config), buffer_path=buffer)
        except Exception as error:
            raise BlockError('load', f'Sink {request.get("block")} could not start: {error}',
                             _user_traceback(), request.get('block')) from None
        _STREAM_SINKS[key] = sink
    messages = request.get('messages') or []
    try:
        sink.batch_write(messages)
    except Exception as error:
        # The connection may be what failed: the next batch makes the sink again.
        _STREAM_SINKS.pop(key, None)
        raise BlockError('run', f'Sink {request.get("block")} failed: {error}',
                         _user_traceback(), request.get('block')) from None
    return dict(written=len(messages))


# ---- stream sources written in Python -----------------------------------------------------
# A source block's class runs as in MageML's executor (batch_read, read or read_async with a
# handler), on a thread of the worker; each `stream_source` request takes the messages its
# handler was given since the last one.


class _RunningSource:
    def __init__(self, source):
        import queue
        import threading

        self.messages = queue.Queue()
        self.error = None
        self.thread = threading.Thread(target=self._run, args=(source,), daemon=True)
        self.thread.start()

    def _run(self, source):
        import asyncio

        from mage_ai.streaming.sources.base import SourceConsumeMethod

        def batch(messages):
            for message in messages or []:
                self.messages.put(message)

        def one(message):
            self.messages.put(message)

        async def one_async(message):
            self.messages.put(message)

        try:
            method = getattr(source, 'consume_method', SourceConsumeMethod.BATCH_READ)
            if method == SourceConsumeMethod.READ:
                source.read(handler=one)
            elif method == SourceConsumeMethod.READ_ASYNC:
                asyncio.run(source.read_async(handler=one_async))
            else:
                source.batch_read(handler=batch)
            self.error = 'the source stopped reading'
        except BaseException as error:  # noqa: B036 - reported to the engine
            self.error = f'{type(error).__name__}: {error}'

    def take(self, limit: int, wait: float) -> List:
        import queue

        taken = []
        deadline = time.monotonic() + wait
        while len(taken) < limit:
            remaining = deadline - time.monotonic()
            try:
                taken.append(self.messages.get(timeout=max(remaining, 0)) if remaining > 0
                             else self.messages.get_nowait())
            except queue.Empty:
                break
        return taken


_STREAM_SOURCES: Dict[str, _RunningSource] = {}


def _stream_source(request: Dict) -> Dict:
    """
    The messages the source block `file` handed on since the last request: up to
    `max_messages`, waiting up to `wait_ms` for the first ones. A source that stopped or
    failed is reported (the engine starts it again).
    """
    file = request['file']
    key = f'{request.get("block")}:{file}'
    running = _STREAM_SOURCES.get(key)
    if running is None:
        from mage_ai.streaming.sources.source_factory import SourceFactory

        try:
            with open(file, encoding='utf-8') as code:
                source = SourceFactory.get_python_source(code.read())
        except Exception as error:
            raise BlockError('load', f'Source {request.get("block")} could not start: {error}',
                             _user_traceback(), request.get('block')) from None
        running = _RunningSource(source)
        _STREAM_SOURCES[key] = running
    messages = running.take(int(request.get('max_messages') or 1000),
                            float(request.get('wait_ms') or 500) / 1000)
    if not messages and running.error and not running.thread.is_alive():
        _STREAM_SOURCES.pop(key, None)
        raise BlockError('run', f'Source {request.get("block")}: {running.error}',
                         '', request.get('block'))
    return dict(messages=messages)


def _end_with_parent(every: float = 1.0) -> None:
    """
    Ends the worker and the processes its blocks started when the process that started it
    is gone. A service killed with SIGKILL runs nothing on its way out: an idle worker saw
    its request pipe close, but one running a block ran it to the end, for as long as it
    took, with nobody to report to (I-786). Armed only in a worker that leads its own
    process group, as the service and MageML start them, so the group holds nothing else.
    """
    if not hasattr(os, 'getpgid') or os.getpgid(0) != os.getpid():
        return
    parent = os.getppid()

    def watch():
        import signal

        while True:
            time.sleep(every)
            if os.getppid() != parent:
                os.killpg(os.getpgid(0), signal.SIGKILL)

    import threading

    threading.Thread(target=watch, name='mage-parent-watch', daemon=True).start()


def serve(requests=None, channel=None) -> None:
    # Requests come on the descriptor MAGE_WORKER_REQUEST_FD names (the service uses 4 and
    # gives the worker /dev/null as stdin), or on stdin when it is not set.
    if requests is None:
        request_fd = _protocol_fd('MAGE_WORKER_REQUEST_FD', None)
        requests = (os.fdopen(request_fd, 'r', encoding='utf-8')
                    if request_fd is not None else sys.stdin)
    # Replies go to file descriptor 3, or the one MAGE_WORKER_REPLY_FD names.
    if channel is None:
        reply_fd = _protocol_fd('MAGE_WORKER_REPLY_FD', 3)
        channel = io.TextIOWrapper(os.fdopen(reply_fd, 'wb', buffering=0), encoding='utf-8')
    _reply(channel, dict(type='ready', protocol=PROTOCOL_VERSION, pid=os.getpid(),
                         python=sys.version.split()[0]))
    for line in requests:
        line = line.strip()
        if not line:
            continue
        request = json.loads(line)
        request_id = request.get('id')
        if request.get('op') == 'shutdown':
            _reply(channel, dict(type='bye', id=request_id))
            return
        # A block that changes directory does not move the next request's.
        directory = os.getcwd()
        # Nor one that replaces sys.stdout or sys.stderr: the end markers and the next
        # block's lines go to the process's own.
        streams = sys.stdout, sys.stderr
        warm = bool(request.get('end_marker'))
        if warm:
            # In MageML's warm processes each block starts as in a fresh one: the project's
            # files as they are now, the environment and import path as the process began.
            _forget_changed_project_modules()
            environ, path = dict(os.environ), list(sys.path)
        # The engine's span for this block: OpenTelemetry in the block's code continues it
        # (the TRACEPARENT environment variable), and so do the processes it starts.
        traced = request.get('traceparent')
        if traced:
            parent_trace = os.environ.get('TRACEPARENT')
            os.environ['TRACEPARENT'] = traced
        try:
            if request.get('op') == 'stream':
                # The reply holds the outputs' JSON: a Polars output is not made a list.
                result = _stream_batch(request)
            elif request.get('op') == 'r_stream_command':
                # How a stream's R program starts: the R setup lives here, not in the engine.
                import importlib

                _r_execution()
                stream = importlib.import_module('mage_service_r.stream')
                result = stream.stream_command(os.environ.get('MAGE_REPO_PATH') or os.getcwd(),
                                               supervised=False,
                                               environment=request.get('r_environment'))
            elif request.get('op') == 'integration_transform':
                result = _integration_transform(request)
            elif request.get('op') == 'stream_sink':
                result = _stream_sink(request)
            elif request.get('op') == 'stream_source':
                result = _stream_source(request)
            elif request.get('op') == 'stream_load':
                # Compiles a stream's blocks (their top-level code runs) without a batch,
                # and says what each takes: the engine sends a table's rows as a file.
                inputs = {b['uuid']: _input_kind(_stream_function(b)) for b in request['chain']}
                result = dict(loaded=list(inputs), inputs=inputs)
            else:
                result = run_block(request)
            message = dict(type='result', id=request_id, ok=True, **result)
        except BlockError as error:
            message = dict(type='result', id=request_id, ok=False, error=error.answer())
        except BaseException as error:  # noqa: B036 - the service must get an answer
            message = dict(type='result', id=request_id, ok=False, error=dict(
                phase='worker', message=f'{type(error).__name__}: {error}',
                details=traceback.format_exc(),
            ))
        finally:
            try:
                os.chdir(directory)
            except OSError:
                pass
            sys.stdout, sys.stderr = streams
            if traced:
                if parent_trace is None:
                    os.environ.pop('TRACEPARENT', None)
                else:
                    os.environ['TRACEPARENT'] = parent_trace
            if warm:
                _remember_project_modules()
                if dict(os.environ) != environ:
                    os.environ.clear()
                    os.environ.update(environ)
                sys.path[:] = path
            if request.get('end_marker'):
                print(f'{END_MARKER}{request_id}', flush=True)
                print(f'{END_MARKER}{request_id}', file=sys.stderr, flush=True)
            sys.stdout.flush()
            sys.stderr.flush()
        message['rss_bytes'] = _rss_bytes()
        _reply(channel, message)


class _KeptOpen(io.TextIOWrapper):
    """
    The worker's stdout and stderr. A block that closes sys.stdout (as code written for a
    script does) only flushes it: closed, the worker failed writing its end marker after
    the block had returned, and the block's run failed with it.
    """

    def close(self) -> None:
        self.flush()


def _kept_open(fd: int) -> _KeptOpen:
    return _KeptOpen(io.FileIO(fd, 'w', closefd=False), encoding='utf-8',
                     errors='backslashreplace', line_buffering=True, write_through=True)


def _handler_target(handler: logging.Handler):
    # Where a handler writes: its file, or its stream; any other handler is only itself.
    return getattr(handler, 'baseFilename', None) or id(getattr(handler, 'stream', handler))


_add_handler = logging.Logger.addHandler


def _add_handler_once(logger: logging.Logger, handler: logging.Handler) -> None:
    """
    Logger.addHandler in a worker: a handler of the same class to the same stream or file
    as one the logger has is not added again. A block that adds a handler each time it runs
    (as code from a script does) printed each line once more per block in a warm process,
    which keeps its loggers; a fresh process printed it once.
    """
    for existing in logger.handlers:
        if type(existing) is type(handler) and (
                _handler_target(existing) == _handler_target(handler)):
            if existing is not handler:
                # A FileHandler opened its file; the block cannot have meant two.
                handler.close()
            return
    _add_handler(logger, handler)


def log_level(value):
    """
    The worker's log level from MAGE_SERVICE_LOG_LEVEL, in any case, and the value when it
    is not a level. `debug` stopped the worker at start (logging wants DEBUG), and with it
    every Python block of the stream (I-1040).
    """
    name = (value or 'INFO').strip().upper()
    name = {'WARN': 'WARNING', 'TRACE': 'DEBUG'}.get(name, name)
    if name in ('DEBUG', 'INFO', 'WARNING', 'ERROR', 'CRITICAL'):
        return name, None
    return 'INFO', value


def main() -> None:
    sys.stdout, sys.stderr = _kept_open(1), _kept_open(2)
    logging.Logger.addHandler = _add_handler_once
    project = os.environ.get('MAGE_REPO_PATH')
    if project:
        # Blocks import shared code as `<project>.utils...` and as `utils...`, after the
        # installed packages, as in `mage run`. This file's folder is not theirs to import.
        here = os.path.dirname(os.path.abspath(__file__))
        sys.path[:] = [path for path in sys.path if os.path.abspath(path or '.') != here]
        _mageml_file('mage_worker_import_path', '..', '..', 'shared',
                     'import_path.py').add_project_to_sys_path(project)
        os.chdir(project)
    level, unknown = log_level(os.environ.get('MAGE_SERVICE_LOG_LEVEL'))
    logging.basicConfig(
        level=level,
        format='%(levelname)s %(name)s: %(message)s',
        stream=sys.stderr,
    )
    if unknown:
        logging.getLogger('mage.worker').warning(
            'MAGE_SERVICE_LOG_LEVEL=%s is not a log level (debug, info, warning, error); '
            'logging at info.', unknown)
    _end_with_parent()
    serve()


if __name__ == '__main__':
    main()

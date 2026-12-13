from __future__ import annotations

import base64
import decimal
import inspect
import io
import sys
import traceback
import uuid
from collections.abc import Generator
from datetime import datetime, timedelta
from enum import Enum
from json import JSONDecoder
from typing import TYPE_CHECKING, Any, Dict, List, Optional, Union

from mage_ai.data_preparation.models.variables.constants import VariableType
from mage_ai.shared.complex import is_model_sklearn, is_model_xgboost

if TYPE_CHECKING:
    import pandas as pd
    import polars as pl

# NumPy, pandas and Polars are not imported here: every logger encodes through this
# module, and importing them cost the scheduler and the CLI about 115 MB. A value can be
# one of their types only once its library is loaded, so encode_complex looks for them in
# sys.modules.


def _is_csr_matrix(obj: Any) -> bool:
    # SciPy is imported only for sparse matrices; an object can be one only once SciPy is
    # loaded. Importing it here cost every block run a second and pulled it into images.
    sparse = sys.modules.get('scipy.sparse')
    return sparse is not None and isinstance(obj, sparse.csr_matrix)


def is_numpy_subdtype(dtype, numpy_type) -> bool:
    """Compare NumPy types and the storage types of pandas extension dtypes."""
    if dtype is None:
        return False
    dtype = getattr(dtype, 'numpy_dtype', dtype)
    try:
        import numpy as np

        return np.issubdtype(dtype, numpy_type)
    except TypeError:
        return False


def is_string_dtype(dtype) -> bool:
    """object under pandas 2, StringDtype under pandas 3."""
    import pandas as pd

    return pd.api.types.is_object_dtype(dtype) or isinstance(dtype, pd.StringDtype)


def _numpy_ints(np) -> tuple:
    return (
        np.int16,
        np.int32,
        np.int64,
        np.int8,
        np.int_,
        np.intc,
        np.integer,
        np.intp,
        np.uint16,
        np.uint32,
        np.uint64,
        np.uint8,
    )


MAX_ITEMS_IN_SAMPLE_OUTPUT = 20


def has_to_dict(obj) -> bool:
    return hasattr(obj, 'to_dict')


# Values JSON encoders write themselves.
JSON_NATIVE_TYPES = (str, int, float, bool, type(None), dict, list, tuple, decimal.Decimal)


# The metadata database's models, looked up in sys.modules like NumPy above: importing them
# here opened the database at import time, before a command chose its project, and `mage
# init` made an empty database named after the folder it ran in.
_DB_MODELS = 'mage_ai.orchestration.db.models.base'


def encode_complex(obj):
    from mage_ai.shared.models import BaseDataClass

    db_models = sys.modules.get(_DB_MODELS)
    if isinstance(obj, set):
        return list(obj)
    elif db_models is not None and isinstance(obj, db_models.BaseModel):
        return obj.__class__.__name__
    elif obj.__class__.__name__ == 'BaseDataClass' or isinstance(obj, BaseDataClass):
        return obj.to_dict()
    elif isinstance(obj, Enum):
        return obj.value
    elif (
        isinstance(obj, datetime)
        or hasattr(obj, 'isoformat')
        and 'method' in type(obj.isoformat).__name__
    ):
        return obj.isoformat()
    elif isinstance(obj, timedelta):
        # pandas Timedeltas have isoformat; datetime.timedelta does not.
        import pandas as pd

        return pd.Timedelta(obj).isoformat()
    elif isinstance(obj, uuid.UUID):
        return str(obj)
    elif type(obj).__module__.startswith('bson'):
        # MongoDB values, such as those of change stream documents.
        return _encode_bson(obj)
    elif isinstance(obj, (bytes, bytearray, memoryview)):
        return bytes(obj).hex()
    encoded = _encode_data_library_value(obj)
    if encoded is not _NOT_ENCODED:
        return encoded
    if _is_csr_matrix(obj):
        return serialize_matrix(obj)
    elif is_model_sklearn(obj) or is_model_xgboost(obj) or inspect.isclass(obj):
        return object_to_uuid(obj)
    elif has_to_dict(obj):
        return obj.to_dict()
    elif isinstance(obj, Generator):
        return object_to_uuid(obj)
    elif isinstance(obj, Exception):
        # Serialize the exception
        return {
            'type': type(obj).__name__,
            'message': str(obj),
            'traceback': traceback.format_tb(obj.__traceback__),
        }

    return obj


_NOT_ENCODED = object()


def _encode_data_library_value(obj):
    """NumPy, pandas and Polars values, for the libraries already loaded."""
    np = sys.modules.get('numpy')
    pd = sys.modules.get('pandas')
    pl = sys.modules.get('polars')
    if np is not None:
        if isinstance(obj, _numpy_ints(np)):
            return int(obj)
        if isinstance(obj, np.floating):
            return float(obj)
        if isinstance(obj, np.complexfloating):
            return {'real': obj.real, 'imag': obj.imag}
        if isinstance(obj, np.ndarray):
            return obj.tolist()
        if isinstance(obj, np.bool_):
            return bool(obj)
        if isinstance(obj, np.void):
            return None
    if pd is not None:
        if isinstance(obj, pd._libs.missing.NAType):
            # pandas.NA as None
            return None
        if isinstance(obj, pd.DataFrame):
            from mage_ai.shared.pandas_utils import missing_as_none

            return missing_as_none(obj).to_dict(orient='records')
    if pl is not None and isinstance(obj, pl.DataFrame):
        return obj.to_dicts()
    if (pd is not None and isinstance(obj, (pd.Index, pd.Series))) or (
        pl is not None and isinstance(obj, pl.Series)
    ):
        return obj.to_list()
    return _NOT_ENCODED


def encode_complex_for_display(obj):
    """
    encode_complex for showing outputs: other objects, such as instances of a user's class,
    as their text. Returned as they were, JSON encoders saw them again and raised "Circular
    reference detected" (upstream #5850). Storage keeps encode_complex, which fails instead
    of writing text in place of the value.
    """
    encoded = encode_complex(obj)
    if encoded is obj and not isinstance(obj, JSON_NATIVE_TYPES):
        return str(obj)
    return encoded


def _encode_bson(obj):
    from bson import Decimal128, ObjectId, Timestamp

    if isinstance(obj, ObjectId):
        return str(obj)
    if isinstance(obj, Timestamp):
        return {'t': obj.time, 'i': obj.inc}
    if isinstance(obj, Decimal128):
        return str(obj.to_decimal())
    return str(obj)


def extract_json_objects(text, decoder=None):
    """Find JSON objects in text, and yield the decoded JSON data

    Does not attempt to look for JSON arrays, text, or other JSON types outside
    of a parent JSON object.

    """
    if decoder is None:
        decoder = JSONDecoder()
    pos = 0
    while True:
        match = text.find('{', pos)
        if match == -1:
            break
        try:
            result, index = decoder.raw_decode(text[match:])
            yield result
            pos = match + index
        except ValueError:
            pos = match + 1


# Levels of lists and dicts a sample keeps: a block that returned a dict nested 2,000 deep
# failed with RecursionError while its sample was made, and the block run failed (Q0).
MAX_DEPTH_IN_SAMPLE_OUTPUT = 20


def sample_output(obj, depth: int = 0):
    if isinstance(obj, (list, dict)) and depth >= MAX_DEPTH_IN_SAMPLE_OUTPUT:
        return ('[...]' if isinstance(obj, list) else '{...}'), True
    if isinstance(obj, list):
        sampled = len(obj) > MAX_ITEMS_IN_SAMPLE_OUTPUT
        sampled_list = []
        for item in obj[:MAX_ITEMS_IN_SAMPLE_OUTPUT]:
            item, item_sampled = sample_output(item, depth + 1)
            if item_sampled:
                sampled = True
            sampled_list.append(item)
        return sampled_list, sampled
    elif isinstance(obj, dict):
        sampled = False
        output = dict()
        for k, v in obj.items():
            v, v_sampled = sample_output(v, depth + 1)
            if v_sampled:
                sampled = True
            output[k] = v
        return output, sampled
    return obj, False


def serialize_matrix(csr_matrix: 'scipy.sparse.csr_matrix') -> Dict:  # noqa: F821
    import scipy.sparse

    with io.BytesIO() as buffer:
        scipy.sparse.save_npz(buffer, csr_matrix)
        buffer.seek(0)
        data = base64.b64encode(buffer.read()).decode('ascii')

    return {'__type__': 'scipy.sparse.csr_matrix', '__data__': data}


def deserialize_matrix(json_dict: Dict) -> 'scipy.sparse.csr_matrix':  # noqa: F821
    import scipy.sparse

    data = json_dict['__data__']
    data = base64.b64decode(data.encode('ascii'))

    with io.BytesIO(data) as buffer:
        buffer.seek(0)
        csr_matrix = scipy.sparse.load_npz(buffer)

    return csr_matrix


def convert_matrix_to_dataframe(csr_matrix: Any) -> pd.DataFrame:
    if _is_csr_matrix(csr_matrix):
        import pandas as pd

        n_columns = csr_matrix.shape[1]
        return pd.DataFrame(csr_matrix.toarray(), columns=[str(i) for i in range(n_columns)])
    return csr_matrix


def polars_to_dict_split(df: pl.DataFrame) -> Dict:
    # rows() keeps each column's own Python type. Going through numpy first fails on a
    # frame mixing datetimes with numbers, because numpy 2 refuses to promote them into
    # one array.
    return dict(columns=df.columns, data=[list(row) for row in df.rows()])


def object_to_hash(obj: Any) -> str:
    return hex(id(obj))


def object_uuid_parts(obj: Any) -> Dict[str, Union[bool, str, List[str]]]:
    if inspect.isclass(obj):
        obj_cls = obj
    else:
        obj_cls = obj.__class__

    return dict(
        module=obj_cls.__module__,
        name=obj_cls.__name__,
    )


def object_to_uuid(obj: Any, include_hash: bool = False) -> str:
    hash_uuid = None
    if include_hash:
        hash_uuid = object_to_hash(obj)

    parts = object_uuid_parts(obj)
    uuid = '.'.join([
        t
        for t in [
            str(parts['module']),
            str(parts['name']),
        ]
        if t
    ])

    if hash_uuid:
        return f'{uuid} {hash_uuid}'

    return uuid


def object_to_dict(
    obj: Any,
    include_hash: bool = True,
    include_uuid: bool = True,
    variable_type: Optional[VariableType] = None,
) -> Dict[str, Union[bool, str, List[str]]]:
    is_class = inspect.isclass(obj)

    data_dict = object_uuid_parts(obj)
    data_dict['type'] = 'class' if is_class else 'instance'
    data_dict['uuid'] = object_to_uuid(obj, include_hash=False)

    if include_uuid:
        data_dict['uuid'] = object_to_uuid(obj, include_hash=False)

    if include_hash and not is_class:
        data_dict['hash'] = object_to_hash(obj)

    if variable_type:
        data_dict['variable_type'] = variable_type.value

    return data_dict

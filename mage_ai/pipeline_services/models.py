"""
ML models in blocks, the same code in Mage and in an exported pipeline service.

    from mage_ai.pipeline_services.models import load_model, model_path

    model = load_model('churn', uri='models:/churn/3')     # an MLflow pyfunc model
    model = load_model('churn', uri='models:/churn/3', flavor='native')  # CatBoost, sklearn
    path = model_path('churn', uri='models:/churn/3')      # its local directory
    service = feature_service('churn', uri='models:/churn/3')  # its Feast feature service
    scores = predict('churn', features, uri='models:/churn/3', key='customer_id')

In Mage, the model comes from MLflow (`MLFLOW_TRACKING_URI`) and is downloaded once per
process. In a service, `mage export service` has put it in the image, with its metadata,
and the same call returns the embedded copy: the service needs no MLflow server and runs
the model version it was exported with.

URIs: `models:/<name>/<version>`, `models:/<name>@<alias>`, `runs:/<run id>/<path>`, or
any artifact URI MLflow can download.

`predict` scores with the model and, in a service whose definition gives the model
challengers, also scores a sample of the inputs with each challenger in the background:
the caller gets the champion's output only, as soon as it has it, and the challengers'
outputs go to shadow records next to the champion's, by input key, for the comparison.

With a rollout (ROLLOUTS.md), the engine sets the share of keyed rows a challenger answers
in `<data>/rollouts/<model>.json`; `predict` sends each row by the hash of its key, so the
same key gets the same model, and serves the champion's output where the challenger fails.
"""
import json
import os
import threading
from pathlib import Path
from typing import Any, Dict, List, Optional

MODELS_DIR_ENV = 'MAGE_SERVICE_MODELS_DIR'
METADATA_FILE = 'mage-model.json'

_lock = threading.Lock()
_downloaded: Dict[str, str] = {}
_loaded: Dict[str, Any] = {}


class ModelNotFound(Exception):
    pass


def _embedded(name: str) -> Optional[Path]:
    directory = os.environ.get(MODELS_DIR_ENV)
    if not directory:
        return None
    path = Path(directory) / name
    return path if path.is_dir() else None


def model_path(name: str, uri: Optional[str] = None) -> str:
    """The local directory of the model's files."""
    embedded = _embedded(name)
    if embedded is not None:
        return str(embedded / 'artifacts')
    if os.environ.get('MAGE_SERVICE'):
        raise ModelNotFound(
            f'The model {name!r} is not in this service. Export the pipeline again with '
            f'--model {name}=<uri>, or call load_model({name!r}, uri=...) with a literal uri '
            'so the export finds it.'
        )
    if not uri:
        raise ModelNotFound(f'The model {name!r} needs a uri, such as models:/{name}/1.')
    with _lock:
        if uri not in _downloaded:
            import mlflow

            from mage_ai.pipeline_services.model_export import download_uri

            _downloaded[uri] = mlflow.artifacts.download_artifacts(
                artifact_uri=download_uri(uri),
            )
        return _downloaded[uri]


def model_metadata(name: str, uri: Optional[str] = None) -> Dict:
    """Version, run, flavors, signature, params and metrics, as recorded at export."""
    embedded = _embedded(name)
    if embedded is not None:
        return json.loads((embedded / METADATA_FILE).read_text(encoding='utf-8'))
    if not uri:
        raise ModelNotFound(f'The model {name!r} needs a uri.')
    from mage_ai.pipeline_services.model_export import describe

    return describe(name, uri)


def load_model(name: str, uri: Optional[str] = None, flavor: Optional[str] = None):
    """
    The model, loaded once per process. flavor: None loads MLflow's pyfunc flavor, which
    has predict; 'native' loads the framework's own object, such as a CatBoostClassifier
    with predict_proba; or a flavor by name, such as 'catboost' or 'sklearn'.
    """
    key = f'{name}|{uri}|{flavor}'
    with _lock:
        if key in _loaded:
            return _loaded[key]
    model = _load_path(model_path(name, uri), flavor)
    with _lock:
        _loaded[key] = model
    return model


def _load_path(path: str, flavor: Optional[str]):
    if flavor == 'native' and not (Path(path) / 'MLmodel').is_file():
        # A model file logged as is, such as model.cbm: read in its own format.
        model = load_artifact(_model_file(path))
    else:
        chosen = _native_flavor(path) if flavor == 'native' else flavor
        import importlib

        module = importlib.import_module(f'mlflow.{chosen or "pyfunc"}')
        model = module.load_model(path)
    return model


def _model_file(path: str) -> str:
    """The one file in a model's artifacts whose suffix names its format."""
    root = Path(path)
    files = [root] if root.is_file() else sorted(
        p for p in root.rglob('*') if p.is_file() and p.suffix.lower() in ARTIFACT_LOADERS
    )
    if len(files) != 1:
        found = ', '.join(str(p.relative_to(root)) for p in files) or 'none'
        raise ModelNotFound(
            f'The model at {path} has no MLmodel file and {len(files)} model files ({found}); '
            'load one with load_artifact(model_path(name) + "/<file>").'
        )
    return str(files[0])


def _native_flavor(path: str) -> str:
    """The framework flavor the model was logged with, from its MLmodel file."""
    import yaml

    mlmodel = Path(path) / 'MLmodel'
    flavors = []
    if mlmodel.is_file():
        flavors = list(
            (yaml.safe_load(mlmodel.read_text(encoding='utf-8')) or {}).get('flavors') or {}
        )
    native = [f for f in flavors if f != 'python_function']
    if not native:
        raise ModelNotFound(
            f'The model at {path} has no framework flavor, only {flavors or "none"}; load it '
            'without flavor= to use pyfunc.'
        )
    return native[0]


# The tag Feast's MLflow integration puts on a model version and its training run.
FEATURE_SERVICE_TAG = 'feast.feature_service'


def feature_service(name: str, uri: Optional[str] = None) -> Optional[str]:
    """
    The Feast feature service the model was trained with, from its feast.feature_service
    tag (the model version's, then its training run's), or None. Blocks pass it to
    FeastClient.get_online_features, so the features follow the model when its alias
    moves to a version trained on another feature service.
    """
    metadata = model_metadata(name, uri)
    return (metadata.get('tags') or {}).get(FEATURE_SERVICE_TAG) or \
        (metadata.get('run_tags') or {}).get(FEATURE_SERVICE_TAG)


# Model files by suffix: the loader that reads them and the module it imports. A suffix
# several frameworks use (.json, .txt, .pt) needs loader=.
ARTIFACT_LOADERS = {
    '.onnx': ('onnx', 'onnxruntime'),
    '.cbm': ('catboost', 'catboost'),
    '.ubj': ('xgboost', 'xgboost'),
    '.skops': ('skops', 'skops'),
    '.safetensors': ('safetensors', 'safetensors'),
    '.pt2': ('torch_export', 'torch'),
    '.keras': ('keras', 'keras'),
    '.joblib': ('joblib', 'joblib'),
    '.pkl': ('pickle', None),
    '.pickle': ('pickle', None),
}
LOADER_MODULES = {
    'onnx': 'onnxruntime', 'catboost': 'catboost', 'xgboost': 'xgboost',
    'lightgbm': 'lightgbm', 'skops': 'skops', 'safetensors': 'safetensors',
    'torch_export': 'torch', 'torchscript': 'torch', 'keras': 'keras', 'joblib': 'joblib',
    'mlflow': 'mlflow',
}
_artifacts: Dict[Any, Any] = {}


def _read(loader: str, path: str, options: Dict) -> Any:
    if loader == 'onnx':
        import onnxruntime

        return onnxruntime.InferenceSession(
            path, providers=options.get('providers') or ['CPUExecutionProvider'],
        )
    if loader == 'catboost':
        return _read_catboost(path)
    if loader == 'xgboost':
        import xgboost

        booster = xgboost.Booster()
        booster.load_model(path)
        return booster
    if loader == 'lightgbm':
        import lightgbm

        return lightgbm.Booster(model_file=path)
    if loader == 'skops':
        import skops.io

        trusted = options.get('trusted')
        try:
            return skops.io.load(path, trusted=trusted)
        except Exception as error:
            if 'untrusted' not in str(error).lower():
                raise
            types = skops.io.get_untrusted_types(file=path)
            raise ValueError(
                f'{path} holds types skops does not trust by default: {", ".join(types)}. '
                'Check them, then pass them: load_artifact(path, trusted=[...]).'
            ) from error
    if loader == 'safetensors':
        from safetensors.torch import load_file

        return load_file(path)
    if loader == 'torch_export':
        import torch

        # A program saved with torch.export.save; .module() is the callable model.
        return torch.export.load(path).module()
    if loader == 'torchscript':
        import torch

        return torch.jit.load(path, map_location=options.get('map_location', 'cpu'))
    if loader == 'keras':
        import keras

        return keras.models.load_model(path)
    if loader == 'mlflow':
        import mlflow.pyfunc

        return mlflow.pyfunc.load_model(path)
    if loader == 'joblib':
        import joblib

        return joblib.load(path)
    if loader == 'pickle':
        import pickle

        with open(path, 'rb') as file:
            return pickle.load(file)
    raise ValueError(f'Unknown loader {loader!r}; use one of {", ".join(sorted(LOADER_MODULES))}, '
                     'pickle, or a function that takes the path.')


# CatBoost losses by the class that trains with them; a model with another loss keeps the
# generic CatBoost.
CATBOOST_CLASSIFIER_LOSSES = frozenset((
    'Logloss', 'CrossEntropy', 'MultiClass', 'MultiClassOneVsAll', 'MultiLogloss',
    'MultiCrossEntropy',
))
CATBOOST_REGRESSOR_LOSSES = frozenset((
    'RMSE', 'MAE', 'Quantile', 'MultiQuantile', 'LogLinQuantile', 'MAPE', 'Poisson', 'Tweedie',
    'Huber', 'Expectile', 'Lq', 'LogCosh', 'RMSEWithUncertainty', 'MultiRMSE', 'SurvivalAft',
))
CATBOOST_RANKER_LOSSES = frozenset((
    'YetiRank', 'YetiRankPairwise', 'PairLogit', 'PairLogitPairwise', 'QueryRMSE',
    'QuerySoftMax', 'StochasticRank', 'LambdaMart', 'QueryCrossEntropy',
))


def _read_catboost(path: str):
    """
    A .cbm file as the class it was saved from: the generic CatBoost returns raw scores from
    predict and has no predict_proba.
    """
    import catboost

    model = catboost.CatBoost().load_model(path)
    loss = str((model.get_all_params() or {}).get('loss_function') or '').split(':')[0]
    for losses, model_class in (
        (CATBOOST_CLASSIFIER_LOSSES, catboost.CatBoostClassifier),
        (CATBOOST_REGRESSOR_LOSSES, catboost.CatBoostRegressor),
        (CATBOOST_RANKER_LOSSES, catboost.CatBoostRanker),
    ):
        if loss in losses:
            return model_class().load_model(path)
    return model


def artifact_path(path: str) -> str:
    """A model file's absolute path: relative paths start at the project, here and in a service."""
    if os.path.isabs(path):
        return path
    # In a service the engine starts the worker with the project's folder in MAGE_REPO_PATH.
    # MageML's settings import packages (Jinja2, PyYAML) that a service's image has only when
    # its blocks import them.
    project = os.environ.get('MAGE_REPO_PATH') if os.environ.get('MAGE_SERVICE_DIR') else None
    if not project:
        from mage_ai.settings.repo import get_repo_path

        project = get_repo_path()
    return os.path.join(project, path)


def load_artifact(path: str, loader: Any = None, **options):
    """
    A model saved in its framework's own format, loaded once per process and reused: an
    exported service loads it on the first request, not on every one. A changed file is
    loaded again.

        model = load_artifact('models/churn.cbm')                 # CatBoost
        model = load_artifact('models/churn.onnx')                # an ONNX Runtime session
        model = load_artifact('models/booster.txt', loader='lightgbm')
        model = load_artifact('models/forecaster.pt', loader=NBEATSModel.load)  # Darts

    loader picks the format when the suffix does not (a name in LOADER_MODULES, 'pickle',
    or a function that takes the path). Pickle and joblib run code from the file when they
    load it: use them only for files you made.
    """
    absolute = artifact_path(path)
    if not os.path.exists(absolute):
        raise ModelNotFound(
            f'No model file at {absolute}. Paths are relative to the project; an exported '
            'service includes the files its blocks name.'
        )
    if loader is None:
        suffix = Path(absolute).suffix.lower()
        if os.path.isdir(absolute) and os.path.exists(os.path.join(absolute, 'MLmodel')):
            loader = 'mlflow'
        elif suffix in ARTIFACT_LOADERS:
            loader = ARTIFACT_LOADERS[suffix][0]
        else:
            raise ValueError(
                f'{path}: the suffix does not say which framework reads it; pass loader=, '
                f'one of {", ".join(sorted(LOADER_MODULES))}, or a function that takes the path.'
            )
    # One entry per file, loader and options: a file replaced in place (a model retrained to
    # the same path) or a loader function made again on each call (a lambda) replaces the
    # entry, instead of keeping every version in a long-running worker's memory.
    slot = (absolute, loader if isinstance(loader, str) else 'function',
            tuple(sorted((k, repr(v)) for k, v in options.items())))
    # The loader itself, not its id(): a collected function's id is reused by the next one,
    # which then got the model another function had loaded.
    version = (os.path.getmtime(absolute), loader)
    with _lock:
        cached = _artifacts.get(slot)
        same_loader = cached and (cached[0][1] == loader if isinstance(loader, str)
                                  else cached[0][1] is loader)
        if cached and cached[0][0] == version[0] and same_loader:
            return cached[1]
    model = loader(absolute) if callable(loader) else _read(loader, absolute, options)
    with _lock:
        _artifacts[slot] = (version, model)
    return model


# ---- champion and challengers -------------------------------------------------------------

SHADOW_DIR_ENV = 'MAGE_SERVICE_SHADOW_DIR'
CHALLENGERS_FILE = 'challengers.json'
# Calls waiting for the challengers; past this, a call is dropped and counted, so a slow
# challenger never holds the champion's path.
SHADOW_QUEUE = int(os.environ.get('MAGE_SERVICE_SHADOW_QUEUE') or 100)

_shadow_queue = None
_shadow_lock = threading.Lock()
_write_lock = threading.Lock()


def challengers(name: str) -> Dict:
    """The model's challengers in this service and the share of inputs they score."""
    embedded = _embedded(name)
    if embedded is None or not (embedded / CHALLENGERS_FILE).is_file():
        return dict(sample=0.0, challengers=[])
    return json.loads((embedded / CHALLENGERS_FILE).read_text(encoding='utf-8'))


def _challenger(name: str, label: str, flavor: Optional[str]):
    key = f'{name}|challenger:{label}|{flavor}'
    with _lock:
        if key in _loaded:
            return _loaded[key]
    path = str(_embedded(name) / 'challengers' / label / 'artifacts')
    model = _load_path(path, flavor)
    with _lock:
        _loaded[key] = model
    return model


def _call(model, method: str, data):
    return getattr(model, method)(data)


def _sampled(key, sample: float) -> bool:
    """The same input key is always in or out of the sample."""
    if sample >= 1:
        return True
    if sample <= 0:
        return False
    import hashlib

    digest = hashlib.sha256(str(key).encode()).digest()
    return int.from_bytes(digest[:4], 'big') / 2**32 < sample


def _keys(data, key: Optional[str]) -> List:
    if key is None:
        return list(range(_length(data)))
    if hasattr(data, 'columns'):
        column = data[key]
        return list(column.to_list() if hasattr(column, 'to_list') else column)
    return [row[key] for row in data]


def _length(data) -> int:
    shape = getattr(data, 'shape', None)
    return int(shape[0]) if shape else len(data)


def _take(data, positions: List[int]):
    if hasattr(data, 'iloc'):
        return data.iloc[positions].copy()
    if hasattr(data, 'filter') and hasattr(data, 'with_row_index'):  # Polars
        return data[positions]
    if hasattr(data, 'shape'):  # NumPy
        return data[positions]
    return [data[p] for p in positions]


def _plain(value):
    if hasattr(value, 'item') and getattr(value, 'shape', None) == ():
        value = value.item()
    if isinstance(value, float):
        return round(value, 9)
    if hasattr(value, 'tolist'):
        return _plain(value.tolist())
    if isinstance(value, (list, tuple)):
        return [_plain(v) for v in value]
    if isinstance(value, dict):
        return {str(k): _plain(v) for k, v in value.items()}
    return value


def _features(data, features: Optional[List[str]]):
    """The columns the model reads, when the data has others, such as the key."""
    return data[features] if features else data


def _rows(output, count: int) -> List:
    """One JSON value per input row: a label, a score, or a row of scores."""
    if hasattr(output, 'to_dict') and hasattr(output, 'columns'):  # pandas or Polars frame
        records = (output.to_dict('records') if hasattr(output, 'iloc')
                   else output.to_dicts())
        rows = [r[next(iter(r))] if len(r) == 1 else r for r in records]
    elif hasattr(output, 'tolist'):
        rows = output.tolist()
    else:
        rows = list(output)
    if len(rows) != count:
        raise ValueError(f'the output has {len(rows)} rows for {count} inputs')
    return [_plain(r) for r in rows]


def _write(name: str, label: str, records: List[Dict]) -> None:
    from datetime import datetime, timezone

    folder = Path(os.environ[SHADOW_DIR_ENV]) / name / label
    folder.mkdir(parents=True, exist_ok=True)
    day = datetime.now(timezone.utc).strftime('%Y-%m-%d')
    lines = ''.join(json.dumps(r, default=str) + '\n' for r in records)
    with _write_lock:
        append_whole(folder / f'{day}.jsonl', lines.encode('utf-8'))


def append_whole(path: Path, data: bytes) -> None:
    """
    Appends data in one write on an O_APPEND descriptor, so records from other processes
    (several Python workers write the same file) never land inside it. A buffered file
    flushes in 8 KB pieces, which interleaved with another worker's lines.
    """
    descriptor = os.open(path, os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o644)
    try:
        view = memoryview(data)
        while view:
            # A short write (a signal, a full disk) leaves the rest for the next call.
            written = os.write(descriptor, view)
            view = view[written:]
    finally:
        os.close(descriptor)


def _now() -> str:
    from datetime import datetime, timezone

    return datetime.now(timezone.utc).isoformat(timespec='milliseconds')


def _shadow_worker(work):
    while True:
        job = work.get()
        try:
            if job.get('kind') == 'served':
                job = dict(job)
                job.pop('kind')
                _score_champion_on_served(**job)
            else:
                _score_challengers(**job)
        except Exception:  # never stops the thread: each call records its own errors
            pass
        finally:
            work.task_done()


def _score_challengers(name, settings, flavor, method, data, keys, champion, champion_ms,
                       champion_version):
    for challenger in settings['challengers']:
        label = challenger['name']
        record = dict(kind='call', at=_now(), rows=len(keys), champion_ms=champion_ms,
                      champion_version=champion_version,
                      challenger_version=challenger.get('version'), error=None)
        rows = []
        try:
            import time

            model = _challenger(name, label, flavor)
            started = time.perf_counter()
            output = _call(model, method, data)
            record['challenger_ms'] = round((time.perf_counter() - started) * 1000, 3)
            for key, mine, theirs in zip(keys, champion, _rows(output, len(keys))):
                rows.append(dict(kind='row', at=record['at'], key=key, champion=mine,
                                 challenger=theirs))
        except Exception as error:
            record['error'] = f'{type(error).__name__}: {error}'
        _write(name, label, [record, *rows])


# ---- rollouts ----------------------------------------------------------------------------

ROLLOUT_DIR_ENV = 'MAGE_SERVICE_ROLLOUT_DIR'
_rollout_cache: Dict[str, tuple] = {}


def rollout_state(name: str) -> Optional[Dict]:
    """
    The model's rollout as the engine set it ({challenger, share, status, ...}), or None.
    Read again when the file changes: a stat per call.
    """
    directory = os.environ.get(ROLLOUT_DIR_ENV)
    if not directory:
        return None
    path = Path(directory) / f'{name}.json'
    try:
        changed = path.stat().st_mtime_ns
    except OSError:
        return None
    cached = _rollout_cache.get(name)
    if cached and cached[0] == changed:
        return cached[1]
    try:
        state = json.loads(path.read_text(encoding='utf-8'))
    except (OSError, ValueError):
        # The engine replaces the file whole; a read error keeps the last state.
        return cached[1] if cached else None
    _rollout_cache[name] = (changed, state)
    return state


def served_by_challenger(name: str, challenger: str, key, share: float) -> bool:
    """
    Whether the challenger answers this key at this share. Salted by model and challenger,
    so it is independent of the shadow sample; the threshold only rises with the share, so
    the keys a smaller share sent stay sent.
    """
    if share >= 1:
        return True
    if share <= 0:
        return False
    import hashlib

    digest = hashlib.sha256(f'{name}|{challenger}|{key}'.encode()).digest()
    return int.from_bytes(digest[:8], 'big') / 2**64 < share


def _merge(parts: List, count: int):
    """The outputs of parts [(positions, output)] as one output in input order."""
    parts = [(positions, output) for positions, output in parts if positions]
    if len(parts) == 1:
        return parts[0][1]
    first = parts[0][1]
    if hasattr(first, 'iloc'):  # pandas
        import pandas as pd

        pieces = []
        for positions, output in parts:
            output = output.copy()
            output.index = positions
            pieces.append(output)
        return pd.concat(pieces).sort_index().reset_index(drop=True)
    if hasattr(first, 'with_row_index') or type(first).__module__.startswith('polars'):
        import polars as pl

        order = [p for positions, _ in parts for p in positions]
        combined = pl.concat([output for _, output in parts])
        return combined[sorted(range(len(order)), key=order.__getitem__)]
    if hasattr(first, 'shape') and hasattr(first, 'dtype'):  # NumPy
        import numpy as np

        arrays = [np.asarray(output) for _, output in parts]
        if len({a.shape[1:] for a in arrays}) != 1:
            raise ValueError('the models give outputs of different shapes')
        merged = np.empty((count,) + arrays[0].shape[1:], dtype=np.result_type(*arrays))
        for (positions, _), array in zip(parts, arrays):
            merged[positions] = array
        return merged
    rows = [None] * count
    for positions, output in parts:
        values = list(output)
        if len(values) != len(positions):
            raise ValueError(f'the output has {len(values)} rows for {len(positions)} inputs')
        for position, value in zip(positions, values):
            rows[position] = value
    return rows


def _predict_rollout(name, data, state, key, flavor, method, features, model, settings):
    """
    The output of a call under a rollout, and the champion's rows and output for the shadow:
    keyed rows the challenger's share covers are scored by it, the rest by the champion;
    rows the challenger fails on are scored by the champion.
    """
    import time

    label = state['challenger']
    share = float(state.get('share') or 0)
    count = _length(data)
    record = dict(kind='serve', at=_now(), rows=count, share=share, status=state.get('status'),
                  step=state.get('step'), champion_rows=0, challenger_rows=0,
                  fallback_rows=0, unkeyed_rows=0, champion_ms=None, challenger_ms=None,
                  error=None)
    if key is None:
        positions = []
        record['unkeyed_rows'] = count
        keys = list(range(count))
    else:
        keys = _keys(data, key)
        positions = [i for i, k in enumerate(keys)
                     if served_by_challenger(name, label, _plain(k), share)]
    chosen = set(positions)
    rest = [i for i in range(count) if i not in chosen]
    parts = []
    if rest:
        started = time.perf_counter()
        part = _call(model, method, _features(_take(data, rest), features)
                     if len(rest) < count else _features(data, features))
        record['champion_ms'] = round((time.perf_counter() - started) * 1000, 3)
        record['champion_rows'] = len(rest)
        parts.append((rest, part))
    served = []
    if positions:
        try:
            challenger = _challenger(name, label, flavor)
            started = time.perf_counter()
            part = _call(challenger, method, _features(_take(data, positions), features)
                         if len(positions) < count else _features(data, features))
            record['challenger_ms'] = round((time.perf_counter() - started) * 1000, 3)
            _rows(part, len(positions))
            output = _merge(parts + [(positions, part)], count)
            record['challenger_rows'] = len(positions)
            served = positions
        except Exception as error:
            record['error'] = f'{type(error).__name__}: {error}'
            record['fallback_rows'] = len(positions)
            started = time.perf_counter()
            part = _call(model, method, _features(_take(data, positions), features))
            fallback_ms = round((time.perf_counter() - started) * 1000, 3)
            record['champion_ms'] = round((record['champion_ms'] or 0) + fallback_ms, 3)
            record['champion_rows'] += len(positions)
            output = _merge(parts + [(positions, part)], count)
    else:
        output = parts[0][1]
    rollout = settings.get('rollout') or {}
    if rollout.get('promote') == 'manual' and key is not None:
        # An A/B test: each row's arm, so outcomes can be joined to it later.
        record['challenger_keys'] = [_plain(keys[p]) for p in served]
    _write(name, label, [record])
    return output, served, keys, record['champion_ms']


def predict(name: str, data, uri: Optional[str] = None, key: Optional[str] = None,
            flavor: Optional[str] = None, method: str = 'predict',
            features: Optional[List[str]] = None):
    """
    The model's output for data (`method`: predict, or predict_proba with flavor='native');
    `features`, when given, are the columns of data the model reads.
    In a service whose definition gives the model challengers, a sample of the inputs (by
    `key`, a column or field of data; the same key is always sampled or not) is also scored
    by each challenger, in a background thread: the champion's output returns at once, and
    the challengers' outputs are written as shadow records for the comparison. A challenger
    that fails, or a full queue, is recorded and never reaches the caller.
    """
    import time

    model = load_model(name, uri, flavor)
    settings = challengers(name)
    state = rollout_state(name) if settings['challengers'] else None
    served: List[int] = []
    if (state and float(state.get('share') or 0) > 0 and os.environ.get(SHADOW_DIR_ENV)
            and any(c['name'] == state.get('challenger') for c in settings['challengers'])):
        output, served, keys, champion_ms = _predict_rollout(
            name, data, state, key, flavor, method, features, model, settings)
    else:
        started = time.perf_counter()
        output = _call(model, method, _features(data, features))
        champion_ms = round((time.perf_counter() - started) * 1000, 3)
        keys = None
    if os.environ.get(AUDIT_DIR_ENV):
        audit(name, data, output, key=key, features=features, flavor=flavor, model=model)
    if not settings['challengers'] or not os.environ.get(SHADOW_DIR_ENV):
        return output
    try:
        keys = keys if keys is not None else _keys(data, key)
        served_set = set(served)
        sampled = [i for i, k in enumerate(keys) if _sampled(k, settings['sample'])]
        _shadow_served(name, state, flavor, method, data, features, keys,
                       [i for i in sampled if i in served_set], output)
        positions = [i for i in sampled if i not in served_set]
        if not positions:
            return output
        champion = _rows(output, len(keys))
        job = dict(
            name=name, settings=settings, flavor=flavor, method=method,
            data=_features(_take(data, positions), features),
            keys=[_plain(keys[p]) for p in positions],
            champion=[champion[p] for p in positions], champion_ms=champion_ms,
            champion_version=(model_metadata(name).get('version')
                              if _embedded(name) is not None else None),
        )
    except Exception as error:
        for challenger in settings['challengers']:
            _write(name, challenger['name'], [dict(kind='call', at=_now(), rows=0,
                                                   error=f'{type(error).__name__}: {error}')])
        return output
    global _shadow_queue
    with _shadow_lock:
        if _shadow_queue is None:
            import queue

            _shadow_queue = queue.Queue(maxsize=SHADOW_QUEUE)
            threading.Thread(target=_shadow_worker, args=(_shadow_queue,), daemon=True,
                             name='mage-challengers').start()
    try:
        _shadow_queue.put_nowait(job)
    except Exception:
        for challenger in settings['challengers']:
            _write(name, challenger['name'], [dict(
                kind='call', at=_now(), rows=len(job['keys']), dropped=True,
                error='dropped: the challengers were behind by a full queue',
            )])
    return output


def _shadow_served(name, state, flavor, method, data, features, keys, positions, output):
    """The champion scores a sample of the rows the challenger served, in the background."""
    if not positions:
        return
    served = _rows(output, len(keys))
    _enqueue(dict(
        kind='served', name=name, label=state['challenger'], flavor=flavor, method=method,
        data=_features(_take(data, positions), features),
        keys=[_plain(keys[p]) for p in positions],
        challenger=[served[p] for p in positions],
    ))


def _score_champion_on_served(name, label, flavor, method, data, keys, challenger):
    import time

    record = dict(kind='call', at=_now(), rows=len(keys), served=True, error=None)
    rows = []
    try:
        model = load_model(name, None, flavor)
        started = time.perf_counter()
        output = _call(model, method, data)
        record['champion_ms'] = round((time.perf_counter() - started) * 1000, 3)
        for key, mine, theirs in zip(keys, _rows(output, len(keys)), challenger):
            rows.append(dict(kind='row', at=record['at'], key=key, champion=mine,
                             challenger=theirs, served=True))
    except Exception as error:
        record['error'] = f'{type(error).__name__}: {error}'
    _write(name, label, [record, *rows])


def _enqueue(job: Dict) -> None:
    global _shadow_queue
    with _shadow_lock:
        if _shadow_queue is None:
            import queue

            _shadow_queue = queue.Queue(maxsize=SHADOW_QUEUE)
            threading.Thread(target=_shadow_worker, args=(_shadow_queue,), daemon=True,
                             name='mage-challengers').start()
    try:
        _shadow_queue.put_nowait(job)
    except Exception:
        _write(job['name'], job['label'], [dict(
            kind='call', at=_now(), rows=len(job['keys']), dropped=True, served=True,
            error='dropped: the challengers were behind by a full queue',
        )])


def wait_for_challengers(timeout: float = 30) -> bool:
    """
    Waits until the challengers scored every queued call (tests, shutdown); False when calls
    are still queued after `timeout` seconds.
    """
    import time

    deadline = time.monotonic() + timeout
    while _shadow_queue is not None:
        if _shadow_queue.unfinished_tasks == 0:
            return True
        if time.monotonic() >= deadline:
            return False
        time.sleep(0.01)
    return True


# ---- audit records -------------------------------------------------------------------------

AUDIT_DIR_ENV = 'MAGE_SERVICE_AUDIT_DIR'
AUDIT_FILE = 'audit.json'
# Keyed hashes of hashed features, so a guessed value cannot be checked against a record.
AUDIT_KEY_ENV = 'MAGE_SERVICE_AUDIT_KEY'

_decision_context: Dict[str, Any] = {}
# Per process: the last record's hash, so each file is a chain a reader can verify.
_chain: Dict[str, str] = {}


def set_decision_context(**values) -> None:
    """The run and block a worker runs now, named by the audit records of its predictions."""
    _decision_context.clear()
    _decision_context.update({k: v for k, v in values.items() if v is not None})


def audit_settings(name: str) -> Optional[Dict]:
    """The model's audit settings in this service, or None when it is not audited."""
    embedded = _embedded(name)
    if embedded is None or not (embedded / AUDIT_FILE).is_file():
        return None
    return json.loads((embedded / AUDIT_FILE).read_text(encoding='utf-8'))


def _hash_value(value) -> str:
    import hashlib
    import hmac

    text = json.dumps(_plain(value), sort_keys=True, default=str).encode()
    secret = os.environ.get(AUDIT_KEY_ENV)
    if secret:
        return hmac.new(secret.encode(), text, hashlib.sha256).hexdigest()
    return hashlib.sha256(text).hexdigest()


def _feature_rows(data, features: Optional[List[str]], count: int) -> List[Dict]:
    frame = _features(data, features)
    if hasattr(frame, 'to_dict') and hasattr(frame, 'iloc'):
        return frame.to_dict('records')
    if hasattr(frame, 'to_dicts'):
        return frame.to_dicts()
    if hasattr(frame, 'tolist'):
        return [dict(enumerate(row)) if isinstance(row, list) else {'0': row}
                for row in frame.tolist()]
    return [dict(row) if isinstance(row, dict) else {'0': row} for row in list(frame)[:count]]


def _reasons(model, data, features, top: int) -> Optional[List[List[Dict]]]:
    """
    Each row's `top` features by contribution to the score (SHAP values), from the model's
    own explainer: CatBoost, XGBoost and LightGBM compute them exactly, without shap. None
    for other models.
    """
    frame = _features(data, features)
    names = list(getattr(frame, 'columns', [])) or [str(i) for i in range(frame.shape[1])]
    contributions = None
    kind = type(model).__module__.split('.')[0]
    if kind == 'catboost':
        contributions = model.get_feature_importance(data=_catboost_pool(frame),
                                                     type='ShapValues')[:, :-1]
    elif kind == 'xgboost':
        import xgboost

        booster = model.get_booster() if hasattr(model, 'get_booster') else model
        matrix = xgboost.DMatrix(frame)
        contributions = booster.predict(matrix, pred_contribs=True)[:, :-1]
    elif kind == 'lightgbm':
        booster = model.booster_ if hasattr(model, 'booster_') else model
        contributions = booster.predict(frame, pred_contrib=True)[:, :-1]
    if contributions is None:
        return None
    rows = []
    for values in contributions:
        ranked = sorted(zip(names, values), key=lambda pair: abs(pair[1]), reverse=True)[:top]
        rows.append([dict(feature=str(f), contribution=round(float(v), 9)) for f, v in ranked])
    return rows


def _catboost_pool(frame):
    import catboost

    return catboost.Pool(frame)


def audit(name: str, data, output, key: Optional[str] = None,
          features: Optional[List[str]] = None, flavor: Optional[str] = None,
          model=None) -> None:
    """
    Writes one append-only record per scored input, before predict returns: when, the input
    key, the model (name, version, digest), the service, pipeline, block (and its code
    digest) and run, the features as the model saw them (or their keyed hash, or masked, by
    column), the output, and the reason codes when the settings ask for them. Each worker
    process writes its own file of the day, and each record carries the hash of the one
    before it there, so a removed or changed record shows.
    """
    settings = audit_settings(name)
    if settings is None:
        return
    import hashlib
    from datetime import datetime, timezone

    count = _length(data)
    keys = _keys(data, key)
    outputs = _rows(output, count)
    rows = _feature_rows(data, features, count)
    stored = settings.get('features', 'values')
    masked = set(settings.get('mask') or [])
    hashed = set(settings.get('hash') or [])
    reasons = None
    if settings.get('reasons') and model is not None:
        try:
            reasons = _reasons(model, data, features, int(settings['reasons']))
        except Exception as error:
            reasons = [[dict(error=f'{type(error).__name__}: {error}')]] * count
    metadata = model_metadata(name) if _embedded(name) is not None else {}
    at = datetime.now(timezone.utc)
    common = dict(
        model=name, version=metadata.get('version'), model_sha256=metadata.get('sha256'),
        service=os.environ.get('MAGE_SERVICE_NAME'),
        service_sha256=os.environ.get('MAGE_SERVICE_SOURCE_SHA256'),
        **_decision_context,
    )
    folder = Path(os.environ[AUDIT_DIR_ENV]) / name
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / f"{at.strftime('%Y-%m-%d')}-{os.getpid()}.jsonl"
    lines = []
    with _write_lock:
        previous = _chain.get(str(path))
        if previous is None and path.exists():
            text = path.read_text(encoding='utf-8').rstrip('\n')
            last = text.rsplit('\n', 1)[-1] if text else ''
            previous = hashlib.sha256(last.encode()).hexdigest() if last else None
        for position in range(count):
            record = dict(at=at.isoformat(timespec='milliseconds'), key=_plain(keys[position]),
                          **common, output=outputs[position])
            values = {str(k): _plain(v) for k, v in rows[position].items()}
            if stored == 'hash':
                record['features_sha256'] = _hash_value(values)
            elif stored == 'values':
                record['features'] = {
                    k: '***' if k in masked else _hash_value(v) if k in hashed else v
                    for k, v in values.items()
                }
            if reasons is not None:
                record['reasons'] = reasons[position]
            record['previous'] = previous
            line = json.dumps(record, default=str, sort_keys=True)
            previous = hashlib.sha256(line.encode()).hexdigest()
            lines.append(line)
        append_whole(path, ''.join(f'{line}\n' for line in lines).encode('utf-8'))
        _chain[str(path)] = previous

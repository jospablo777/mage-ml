import os
import threading
import time
from pathlib import Path
from typing import Dict, List, Optional, Tuple, Union

import yaml

try:
    from yaml import CSafeLoader as Loader
except ImportError:
    from yaml import SafeLoader as Loader


def trim_strings(data: Union[Dict, List, str]) -> Union[Dict, List, str]:
    if isinstance(data, dict):
        return {k: trim_strings(v) for k, v in data.items()}
    elif isinstance(data, list):
        return [trim_strings(item) for item in data]
    elif isinstance(data, str):
        return data.rstrip()  # Remove trailing whitespace and newlines
    else:
        return data


def load_yaml(data):
    return yaml.load(data, Loader=Loader)


# metadata.yaml of each pipeline as read last, by path: (mtime_ns, size, config).
_PIPELINE_CONFIGS: Dict[str, Tuple[int, int, Dict]] = {}
_PIPELINE_CONFIGS_LOCK = threading.Lock()
# A file changed this recently is read again each time: on a file system that keeps times to
# the second, a second write of the same size in that second keeps the time and the size
# (git's racy entries).
RECENT_NS = 2_000_000_000


def unchanged_since(stat: os.stat_result, kept: Optional[Tuple]) -> bool:
    """Whether a file kept with its (mtime_ns, size, ...) is as it was: same time and size,
    and old enough that a write in the same tick cannot hide behind them."""
    return bool(kept) and kept[0] == stat.st_mtime_ns and kept[1] == stat.st_size \
        and time.time_ns() - stat.st_mtime_ns > RECENT_NS


def pipeline_configs(repo_path: str) -> List[Tuple[str, Dict]]:
    """
    Each pipeline's metadata.yaml in the project, in folder order, as (folder, config); a file
    that cannot be read or is not YAML is left out. Parsed with libyaml and kept until the
    file changes: pages that scan every pipeline for its blocks' settings (the Workers page,
    the block chips) parsed each file four times in pure Python, 1.4 s on 200 pipelines.
    The configs are shared, so callers do not change them.
    """
    root = Path(repo_path) / 'pipelines'
    if not root.is_dir():
        return []
    found = []
    for metadata in sorted(root.glob('*/metadata.yaml')):
        key = str(metadata)
        try:
            stat = os.stat(key)
        except OSError:
            continue
        with _PIPELINE_CONFIGS_LOCK:
            kept = _PIPELINE_CONFIGS.get(key)
        if unchanged_since(stat, kept):
            config = kept[2]
        else:
            try:
                config = load_yaml(metadata.read_text(encoding='utf-8')) or {}
            except (OSError, yaml.YAMLError):
                continue
            if not isinstance(config, dict):
                continue
            with _PIPELINE_CONFIGS_LOCK:
                _PIPELINE_CONFIGS[key] = (stat.st_mtime_ns, stat.st_size, config)
        found.append((metadata.parent.name, config))
    return found

"""
Removing a worker that no block uses.
"""
import json
import shutil
from pathlib import Path
from typing import Dict

from mage_ai.data_preparation import environments
from mage_ai.data_preparation.environments import PipelineEnvironmentError

from .base import _worker
from .listing import usage

# How long a delete waits for a running prepare of the worker.
PREPARE_WAIT_SECONDS = 120


def delete(repo_path: str, alias: str) -> Dict:
    """Removes the worker's folder and its prepared environments; refused while a block
    runs in it, naming those blocks."""
    worker = _worker(repo_path, alias, broken_ok=True)
    used = usage(repo_path).get(worker.alias) or []
    if used:
        where = '; '.join(f'{u["pipeline"]} ({", ".join(u["blocks"])})' for u in used)
        raise PipelineEnvironmentError(
            f'Python worker {worker.alias} runs blocks of {len(used)} pipeline'
            f'{"" if len(used) == 1 else "s"}: {where}. Choose another worker for them '
            'first.')
    # A prepare that runs would write its environment after the folder is gone, and leave it
    # behind: the delete waits for it (they take seconds), up to PREPARE_WAIT_SECONDS.
    if not environments.wait_for_prepare(repo_path, worker.alias, PREPARE_WAIT_SECONDS):
        raise PipelineEnvironmentError(
            f'Python worker {worker.alias} is being prepared; delete it when that ends.')
    source = str(Path(worker.definition).resolve())
    removed = 0
    for marker in environments.environments_dir().glob(f'*/{environments.MARKER}'):
        try:
            recorded = json.loads(marker.read_text(encoding='utf-8'))
        except (OSError, ValueError):
            continue
        if recorded.get('source') == source or (
                worker.directory is not None and marker.parent == worker.directory):
            marker.unlink(missing_ok=True)
            shutil.rmtree(marker.parent, ignore_errors=True)
            removed += 1
    shutil.rmtree(worker.definition)
    return dict(name=worker.alias, environments_removed=removed)

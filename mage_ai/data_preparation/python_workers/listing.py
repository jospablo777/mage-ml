"""
Where each worker is used, and the overview and detail of the Workers page.
"""
import json
from pathlib import Path
from typing import Dict, List

from mage_ai.data_preparation import environments

from .audits import cached_audit
from .base import _lock_text, _project, _worker, server_platform
from .versions import cached_held_back


def usage(repo_path: str) -> Dict[str, List[Dict]]:
    """
    The pipelines whose Python blocks run in each worker, from their metadata.yaml (blocks
    are not loaded): {alias: [{pipeline, name, blocks, default}]}, default when the
    pipeline's own setting chose it.
    """
    from mage_ai.shared.yaml import pipeline_configs

    found: Dict[str, List[Dict]] = {}
    for folder, config in pipeline_configs(repo_path):
        default = ((config.get('environment') or {}).get('worker')
                   if isinstance(config.get('environment'), dict) else None)
        by_worker: Dict[str, List[str]] = {}
        for block in config.get('blocks') or []:
            if (block.get('language') or 'python') != 'python':
                continue
            if block.get('type') not in environments.SUPPORTED_BLOCK_TYPES:
                continue
            chosen = (block.get('configuration') or {}).get('python_worker') or default
            if not chosen:
                continue
            alias = environments.normalized_alias(chosen)
            if alias in environments.BUILTIN_WORKERS:
                continue
            alias = environments._folder_alias(repo_path, alias)
            by_worker.setdefault(alias, []).append(block.get('uuid'))
        for alias, blocks in by_worker.items():
            found.setdefault(alias, []).append(dict(
                pipeline=folder,
                name=config.get('name') or folder,
                blocks=blocks,
                default=bool(default) and environments._folder_alias(
                    repo_path, environments.normalized_alias(default)) == alias,
            ))
    return found


def overview(repo_path: str) -> List[Dict]:
    """Every worker for the Workers page, with where it is used and its last security
    check (kept from before: listing runs no audit)."""
    import column_atlas_native

    used = usage(repo_path)
    described = {w['name']: w for w in environments.describe_workers(repo_path)}
    workers = []
    for alias, worker in environments.named_workers(repo_path).items():
        lock = _lock_text(worker)
        size = None
        if lock:
            try:
                size = json.loads(column_atlas_native.worker_lock_size(
                    lock, server_platform(), worker.python))['bytes']
            except ValueError:
                size = None
        item = dict(described.get(alias) or {})
        item.update(
            name=alias,
            label=worker.label,
            description=worker.description,
            python=worker.python,
            combine=worker.combine,
            memory_limit=worker.memory_limit,
            definition=worker.relative_definition(),
            locked=lock is not None,
            prepared=worker.prepared,
            dependencies=list(_project(worker).get('dependencies') or []),
            size_bytes=size,
            used_by=used.get(alias, []),
            security=cached_audit(worker),
            held_back=cached_held_back(worker),
        )
        workers.append(item)
    # Listed with why, so the page can say it and open the file to fix it.
    for alias, info in environments.broken_workers(repo_path).items():
        workers.append(dict(
            name=alias, label=None, description=None, python=None,
            definition=info['definition'], broken=info['reason'], locked=False,
            prepared=False, dependencies=[], size_bytes=None,
            used_by=used.get(alias, []), security=dict(state='unchecked'), held_back=[],
        ))
    return sorted(workers, key=lambda w: w['name'])


def detail(repo_path: str, alias: str) -> Dict:
    """One worker with each package it locks: its version, size, and whether the worker
    declares it or another package needs it."""
    import column_atlas_native

    worker = _worker(repo_path, alias, broken_ok=True)
    [item] = [w for w in overview(repo_path) if w['name'] == worker.alias]
    item['pyproject'] = (Path(worker.definition) / 'pyproject.toml').read_text(
        errors='replace', encoding='utf-8')
    if item.get('broken'):
        item['packages'] = []
        return item
    lock = _lock_text(worker)
    declared = {
        environments._requirement_name(d) for d in item['dependencies']
    }
    packages = []
    if lock:
        try:
            packages = json.loads(column_atlas_native.worker_lock_packages(
                lock, server_platform(), worker.python))
        except ValueError as error:
            # Shown on its page; saving the packages or the file locks it again.
            item['lock_problem'] = (
                f'{worker.relative_definition()}/{error} Save the packages again to lock '
                'them anew.')
    for package in packages:
        package['declared'] = package['name'] in declared
    item['packages'] = packages
    return item

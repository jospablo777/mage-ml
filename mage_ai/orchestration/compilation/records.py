"""
What a compilation compiled: fingerprints of the code and its environments, and the record
saved for the pipeline.
"""
from typing import Dict, Optional

from .base import (
    Compilation,
    _block_type,
    _code,
    _environment_of,
    _language,
    compiled_blocks,
)


def code_fingerprint(pipeline) -> str:
    """The pipeline's part of a compilation: the Python, R and Rust blocks' code,
    configuration and upstream blocks, and the fusion settings."""
    import hashlib
    import json

    from mage_ai.orchestration import fusion

    digest = hashlib.sha256(fusion.block_fusion_mode(pipeline).encode())
    digest.update(b'keep' if getattr(pipeline, 'keep_block_outputs', False) else b'plan')
    for block in sorted(compiled_blocks(pipeline), key=lambda b: b.uuid):
        digest.update(f'\0{block.uuid}\0{_language(block)}\0{_block_type(block)}\0'.encode())
        digest.update(json.dumps(
            [block.configuration or {}, list(block.upstream_block_uuids or [])],
            sort_keys=True, default=str,
        ).encode())
        digest.update(_code(block).encode())
    return digest.hexdigest()[:32]


def environment_fingerprint(pipeline) -> str:
    """The Rust workspaces' part: the manifest, toolchain and locked dependencies of each
    Rust environment the blocks use, without the block crates that compiling itself adds
    to Cargo.lock."""
    import hashlib

    from mage_ai.data_preparation.models.block.rust import build as rust_build
    from mage_ai.data_preparation.models.block.rust import workspace as ws

    environments = sorted({
        _environment_of(b) for b in compiled_blocks(pipeline) if _language(b) == 'rust'
    } | {'default'})
    digest = hashlib.sha256()
    for environment in environments:
        try:
            root = ws.workspace_root(pipeline.repo_path, environment)
            if environment != 'default':
                # The default's digest stays as before named environments existed.
                digest.update(f'\0{environment}\0'.encode())
            for name in ('Cargo.toml', 'rust-toolchain.toml'):
                path = root / name
                if path.is_file():
                    digest.update(path.read_bytes())
            lock = root / 'Cargo.lock'
            if lock.is_file():
                digest.update(rust_build._lock_fingerprint(lock).encode())
        except Exception:
            pass
    return digest.hexdigest()[:32]


def fingerprint(pipeline) -> str:
    """What a compilation covers; a changed fingerprint means it no longer holds."""
    return f'{code_fingerprint(pipeline)}:{environment_fingerprint(pipeline)}'


def _record_path(pipeline) -> str:
    import os

    from mage_ai.settings.repo import get_variables_dir

    return os.path.join(get_variables_dir(repo_path=pipeline.repo_path), 'compilations',
                        f'{pipeline.uuid}.json')


def _save_record(compilation: Compilation, pipeline, state: str) -> None:
    import json
    import os

    path = _record_path(pipeline)
    os.makedirs(os.path.dirname(path), exist_ok=True)
    record = dict(compilation.to_dict(), state=state, fingerprint=compilation.fingerprint)
    with open(path + '.tmp', 'w', encoding='utf-8') as file:
        json.dump(record, file, default=str)
    os.replace(path + '.tmp', path)


def _read_record(pipeline) -> Optional[Dict]:
    import json

    try:
        with open(_record_path(pipeline), encoding='utf-8') as file:
            record = json.load(file)
    except (OSError, ValueError):
        return None
    return record if isinstance(record, dict) else None


def last_compiled(pipeline, record: Optional[Dict] = None) -> Optional[Dict]:
    """
    The pipeline's last finished compilation, kept across restarts: when it finished, its
    state and whether the code still matches it (up_to_date). None when it never compiled.
    """
    record = record or _read_record(pipeline)
    if record is None:
        return None
    return dict(
        finished_at=record.get('finished_at'),
        state=record.get('state'),
        units=len(record.get('units') or []),
        up_to_date=record.get('state') == 'completed'
        and record.get('fingerprint') == fingerprint(pipeline),
    )

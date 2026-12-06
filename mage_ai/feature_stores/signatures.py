"""
Training signatures kept in the project (FEATURE_STORES_PAGE.md):
`feature_signatures/<service>/<digest12>.json`, one file per distinct signature, with when
it was saved. Committed with the code, so a model's training commit has the signature it
was trained with; the Feature stores page compares each service with its newest one.
"""
import json
import os
from datetime import datetime, timezone
from typing import Dict, List, Optional

FOLDER = 'feature_signatures'


def _folder(repo_path: str, service: str) -> str:
    if not service or '/' in service or service.startswith('.'):
        raise ValueError(f'{service!r} is not a feature service name.')
    return os.path.join(repo_path, FOLDER, service)


def save(repo_path: str, signature: Dict) -> Dict:
    """Saves the signature (once per digest); returns its entry."""
    folder = _folder(repo_path, signature['feature_service'])
    os.makedirs(folder, exist_ok=True)
    path = os.path.join(folder, f"{signature['digest'][:12]}.json")
    if not os.path.exists(path):
        saved = dict(signature, saved_at=datetime.now(timezone.utc).isoformat(timespec='seconds'))
        temporary = path + '.tmp'
        with open(temporary, 'w', encoding='utf-8') as file:
            json.dump(saved, file, indent=2, sort_keys=True)
            file.write('\n')
        os.replace(temporary, path)
    return _entry(repo_path, path)


def _entry(repo_path: str, path: str) -> Dict:
    with open(path, encoding='utf-8') as file:
        saved = json.load(file)
    return dict(path=os.path.relpath(path, repo_path), digest=saved['digest'],
                saved_at=saved.get('saved_at'), signature=saved)


def saved(repo_path: str, service: str) -> List[Dict]:
    """The service's saved signatures, newest first."""
    folder = _folder(repo_path, service)
    if not os.path.isdir(folder):
        return []
    entries = []
    for name in os.listdir(folder):
        if name.endswith('.json'):
            try:
                entries.append(_entry(repo_path, os.path.join(folder, name)))
            except (OSError, ValueError, KeyError):
                continue
    return sorted(entries, key=lambda e: e.get('saved_at') or '', reverse=True)


def latest(repo_path: str, service: str) -> Optional[Dict]:
    found = saved(repo_path, service)
    return found[0] if found else None

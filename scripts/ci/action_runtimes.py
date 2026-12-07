"""
The JavaScript runtime of every GitHub Action the workflows use, from each action's own
action.yml at the pinned version, and of the actions a composite action calls. Exits
non-zero when one runs on a Node version GitHub deprecated: those print a warning in every
job and stop working when GitHub removes the runtime (Node 20, 2026).

    python scripts/ci/action_runtimes.py            check .github
    GITHUB_TOKEN=... python scripts/ci/action_runtimes.py

Reads the GitHub API (contents of each action at its ref); GITHUB_TOKEN raises the rate
limit. Local actions (./...) and docker:// images are skipped.
"""
import base64
import json
import os
import re
import sys
import urllib.error
import urllib.request
from pathlib import Path
from typing import Callable, Dict, Iterable, List, Optional, Set, Tuple

DEPRECATED = {'node12', 'node16', 'node20'}
USES = re.compile(r'^\s*(?:-\s*)?uses:\s*["\']?([^\s"\'#]+)', re.M)
USING = re.compile(r'^\s*using:\s*["\']?([\w-]+)', re.M)

Action = Tuple[str, str, str]  # repository, path inside it, ref


def parse_uses(text: str) -> List[Action]:
    """The remote actions a workflow or action.yml calls, as (repository, path, ref)."""
    found = []
    for spec in USES.findall(text):
        if spec.startswith(('./', 'docker://')) or '@' not in spec:
            continue
        name, ref = spec.rsplit('@', 1)
        parts = name.split('/')
        repository = '/'.join(parts[:2])
        path = '/'.join(parts[2:])
        found.append((repository, path, ref))
    return found


def fetch_action(repository: str, path: str, ref: str) -> Optional[str]:
    """The action.yml (or action.yaml) of an action at ref, from the GitHub API."""
    headers = {'Accept': 'application/vnd.github+json'}
    token = os.getenv('GITHUB_TOKEN') or os.getenv('GH_TOKEN')
    if token:
        headers['Authorization'] = f'Bearer {token}'
    prefix = f'{path}/' if path else ''
    for name in ('action.yml', 'action.yaml'):
        url = f'https://api.github.com/repos/{repository}/contents/{prefix}{name}?ref={ref}'
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers=headers),
                                        timeout=30) as response:
                return base64.b64decode(json.load(response)['content']).decode()
        except urllib.error.HTTPError as error:
            if error.code != 404:
                raise
    return None


def runtimes(
    actions: Iterable[Action],
    fetch: Callable[[str, str, str], Optional[str]] = fetch_action,
    depth: int = 3,
) -> Dict[Action, str]:
    """Each action's runs.using, following the actions composite actions call."""
    seen: Dict[Action, str] = {}
    queue = [(action, 0) for action in actions]
    while queue:
        action, level = queue.pop(0)
        if action in seen:
            continue
        text = fetch(*action)
        if text is None:
            seen[action] = 'unknown'
            continue
        match = USING.search(text)
        seen[action] = match.group(1) if match else 'unknown'
        if seen[action] == 'composite' and level < depth:
            queue.extend((inner, level + 1) for inner in parse_uses(text))
    return seen


def workflow_actions(root: Path) -> Dict[Action, Set[str]]:
    """The actions each file under .github uses, with the files that use them."""
    used: Dict[Action, Set[str]] = {}
    for file in sorted(root.rglob('*.y*ml')):
        for action in parse_uses(file.read_text(encoding='utf-8')):
            used.setdefault(action, set()).add(str(file))
    return used


def main() -> int:
    root = Path(__file__).resolve().parents[2] / '.github'
    used = workflow_actions(root)
    found = runtimes(used)
    bad = sorted(a for a, runtime in found.items() if runtime in DEPRECATED)
    unknown = sorted(a for a, runtime in found.items() if runtime == 'unknown')
    for repository, path, ref in sorted(found):
        name = f'{repository}/{path}' if path else repository
        print(f'{found[(repository, path, ref)]:>10}  {name}@{ref}')
    for action in unknown:
        print(f'Could not read the action.yml of {action[0]}/{action[1]}@{action[2]}.')
    for repository, path, ref in bad:
        name = f'{repository}/{path}' if path else repository
        where = ', '.join(sorted(used.get((repository, path, ref), {'a composite action'})))
        print(f'{name}@{ref} runs on {found[(repository, path, ref)]}, which GitHub '
              f'deprecated; use a release on node24 ({where}).')
    return 1 if bad else 0


if __name__ == '__main__':
    sys.exit(main())

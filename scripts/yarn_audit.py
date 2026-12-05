"""
Fails on frontend advisories that have a fixed version, and reports those with no fixed
version as warnings: yarn audit fails on both, so an advisory nobody can fix would keep
the check red and hide new ones. An advisory in ACCEPTED is reported as a notice while every
path it comes through is one listed there with its reason; through any other path it fails.

    cd mage_ai/frontend && yarn audit --json | python ../../scripts/yarn_audit.py
"""
import json
import sys

NO_FIX = '<0.0.0'

# Advisory: {path: why it cannot reach MageML}.
ACCEPTED = {
    # 2026-12-04. glob 7 (fixed only in 14.0.6): ellipsize declares tape, a test runner, as a
    # dependency, and its index.js requires nothing, so tape and glob never load.
    'GHSA-c6wh-w8c3-cv3g': {
        'reaflow>ellipsize>tape>glob': 'ellipsize never loads tape, which brings glob',
    },
}


def main(lines) -> int:
    advisories = {}
    for line in lines:
        try:
            entry = json.loads(line)
        except ValueError:
            continue
        if entry.get('type') != 'auditAdvisory':
            continue
        data = entry['data']
        advisory = data['advisory']
        key = advisory.get('github_advisory_id') or advisory['id']
        found = advisories.setdefault(key, dict(advisory=advisory, paths=set()))
        found['paths'].add(data['resolution']['path'])
    fixable = 0
    for key, found in sorted(advisories.items()):
        advisory = found['advisory']
        path = sorted(found['paths'])[0]
        text = (
            f"{advisory['severity']} {advisory['module_name']} {advisory['vulnerable_versions']}: "
            f"{advisory['title']} ({key}), through {path}"
        )
        accepted = ACCEPTED.get(key, {})
        if found['paths'] <= set(accepted):
            print(f'::notice title=Accepted::{text}: {accepted[path]}')
        elif advisory.get('patched_versions') == NO_FIX:
            print(f'::warning title=No fixed version::{text}')
        else:
            fixable += 1
            print(f"::error title=Fixed in {advisory['patched_versions']}::{text}")
    print(f'{fixable} advisories with a fix to make, {len(advisories) - fixable} without or '
          'accepted.')
    return 1 if fixable else 0


if __name__ == '__main__':
    sys.exit(main(sys.stdin))

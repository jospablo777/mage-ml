"""
Keeps the repository's GitHub Actions caches under the budget that lets new caches save.

Above 10 GB the account's budget makes the cache read only: the integration groups could not
save their Rust blocks build, and six jobs compiled Polars from scratch on every run (23 to
110 minutes each, 2026-12-07; CI_SPLIT.md). Most of the usage was superseded entries: an
older key of the same cache, left behind when a lock file changed.

A cache's family is its key without its hash parts (the hex segments a lock or file digest
adds). The newest entry of each family (by last use) is kept; the others are deleted once
they are a day old, so a run that restored one a moment ago keeps it. Over the budget, the
superseded entries of that day go too, oldest first, until it fits: a job that restored one
has its files already, and several pushes in a day that change the Rust sources left two
4 GB entries per family (2026-12-13). If the newest entries alone still exceed the budget,
the script says which are largest and exits 1, for a person to decide; it never deletes the
newest entry of a family.

Since 2026-12-08 a $3 monthly budget lets caches save above 10 GB, up to the repository's
30 GB limit (about $0.07 per GB-month above 10 GB). 25 GB leaves room below that limit, where
GitHub starts evicting caches, for one new Rust blocks key.

    python scripts/ci/cache_janitor.py --repo owner/name [--budget-gb 25] [--dry-run]
"""
import argparse
import json
import re
import subprocess
import sys
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Dict, List

HASH_PART = re.compile(r'^[0-9a-f]{8,}$')


@dataclass(frozen=True)
class Cache:
    id: int
    key: str
    ref: str
    size: int
    last_accessed: datetime


def family(cache: Cache) -> str:
    """The key without its hash segments, per branch: caches of other refs never compete. A
    build that stopped halfway (-partial-<run>) is of the family it continues."""
    parts = [part for part in cache.key.split('-')
             if part != 'partial' and not HASH_PART.match(part)]
    return f'{cache.ref}:{"-".join(parts)}'


def superseded(caches: List[Cache], now: datetime, grace=timedelta(days=1)) -> List[Cache]:
    """Entries older than grace that a newer entry of their family replaces."""
    newest: Dict[str, Cache] = {}
    for cache in caches:
        name = family(cache)
        if name not in newest or cache.last_accessed > newest[name].last_accessed:
            newest[name] = cache
    return sorted(
        (c for c in caches
         if newest[family(c)].id != c.id and now - c.last_accessed >= grace),
        key=lambda c: c.last_accessed,
    )


def _gh(args: List[str]) -> str:
    return subprocess.run(['gh', *args], check=True, capture_output=True, text=True).stdout


def list_caches(repo: str) -> List[Cache]:
    pages = json.loads(_gh(['api', '--paginate', '--slurp',
                            f'repos/{repo}/actions/caches?per_page=100']))
    caches = []
    for page in pages:
        for item in page.get('actions_caches', []):
            caches.append(Cache(
                id=item['id'], key=item['key'], ref=item.get('ref') or '',
                size=int(item.get('size_in_bytes') or 0),
                last_accessed=datetime.fromisoformat(
                    item['last_accessed_at'].replace('Z', '+00:00')),
            ))
    return caches


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split('\n\n')[0])
    parser.add_argument('--repo', required=True)
    parser.add_argument('--budget-gb', type=float, default=25.0)
    parser.add_argument('--dry-run', action='store_true')
    args = parser.parse_args(argv)

    caches = list_caches(args.repo)
    gone = superseded(caches, datetime.now(timezone.utc))
    for cache in gone:
        print(f'{"would delete" if args.dry_run else "deleting"} {cache.key} ({cache.ref}, '
              f'{cache.size / 1e9:.2f} GB, last used {cache.last_accessed:%Y-%m-%d %H:%M})')
        if not args.dry_run:
            _gh(['api', '-X', 'DELETE', f'repos/{args.repo}/actions/caches/{cache.id}'])
    kept = [c for c in caches if c not in gone]
    total = sum(c.size for c in kept) / 1e9
    # Over the budget: the superseded entries still in their day of grace, oldest first.
    for cache in superseded(kept, datetime.now(timezone.utc), grace=timedelta(0)):
        if total <= args.budget_gb:
            break
        print(f'{"would delete" if args.dry_run else "deleting"} {cache.key} ({cache.ref}, '
              f'{cache.size / 1e9:.2f} GB, superseded, over the budget)')
        if not args.dry_run:
            _gh(['api', '-X', 'DELETE', f'repos/{args.repo}/actions/caches/{cache.id}'])
        kept.remove(cache)
        total -= cache.size / 1e9
    print(f'{len(kept)} caches kept, {total:.2f} GB (budget {args.budget_gb} GB)')
    if total > args.budget_gb:
        for cache in sorted(kept, key=lambda c: -c.size)[:5]:
            print(f'  {cache.size / 1e9:.2f} GB {cache.key} ({cache.ref})')
        print('Over the budget with only the newest cache of each family: new caches will '
              'not save. Decide which to drop (CI_SPLIT.md).', file=sys.stderr)
        return 1
    return 0


if __name__ == '__main__':
    sys.exit(main())

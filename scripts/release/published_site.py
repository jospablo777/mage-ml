#!/usr/bin/env python3
"""
The package index as the newest release published it, in a folder:

    python3 scripts/release/published_site.py <new folder>

GitHub Pages serves one site and a deployment replaces all of it, so the website goes up with
the index (simple/, install/, release-manifest.json, SHA256SUMS), and a release builds its
index on the previous one. Both read it here, from the release-site.tar.gz that every release
carries, and not from the live site: an error of the site (it answers 429 to a busy address)
passed for "no release yet", and the next index would have lost every older version.

The installer files of a release (install/vX.Y.Z/) are only in its own archive, and people pin
their builds to that address, so they come from every release and not only from the newest.

The folder is not created when the repository has no published release. Any other problem is an
error. --release waits for a release that was published just now to be listed. Needs the gh
command signed in (GH_TOKEN), and the repository in GITHUB_REPOSITORY or --repository. It uses
only the standard library.
"""
import argparse
import json
import os
import subprocess
import sys
import tarfile
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path, PurePosixPath
from typing import Dict, List, Optional

ASSET = 'release-site.tar.gz'
ROOT = 'site'
REQUIRED = ('release-manifest.json', 'simple/index.html', 'SHA256SUMS')
MAX_BYTES = 64 * 1024 * 1024
WAIT_SECONDS = 60
RETRY_WAITS = (1, 4)
# Published before the archives were signed (0.5.0): their installer files stay out.
UNSIGNED = ('v0.1.0', 'v0.1.1', 'v0.2.0', 'v0.3.0', 'v0.4.0')


class SiteError(RuntimeError):
    """The index of the newest release can't be read or can't be trusted."""


def gh(*args: str) -> str:
    # One call in the twenty or more of a run fails now and then: GitHub's answer, or the
    # signing keys that `gh attestation` fetches first.
    for wait in (*RETRY_WAITS, None):
        done = subprocess.run(['gh', *args], capture_output=True, text=True)
        if not done.returncode:
            return done.stdout
        if wait is not None:
            time.sleep(wait)
    raise SiteError(f'gh {" ".join(args)} failed: {(done.stderr or done.stdout).strip()}')


def releases(repository: str, listed: Optional[str] = None) -> List[str]:
    """
    The tags of the published releases that carry an index, the one published last first,
    prereleases included, as each one deployed its index. The first is not always the one
    marked latest: that mark is set by hand, after the release. With `listed`, only once that
    release is among them.
    """
    deadline = time.monotonic() + WAIT_SECONDS
    while True:
        pages = json.loads(
            gh('api', '--paginate', '--slurp', f'repos/{repository}/releases?per_page=100'))
        published = {
            release['tag_name']: release['published_at'] for page in pages for release in page
            if not release['draft'] and any(a['name'] == ASSET for a in release['assets'])
        }
        if listed is None or listed in published:
            return sorted(published, key=published.__getitem__, reverse=True)
        if time.monotonic() > deadline:
            raise SiteError(f'{listed} is not a published release with {ASSET}')
        time.sleep(5)


def files_of(archive: Path) -> Dict[str, bytes]:
    """The files of the archive by their path in the site. Anything unusual is an error."""
    files: Dict[str, bytes] = {}
    size = 0
    with tarfile.open(archive, 'r:gz') as tar:
        for member in tar:
            path = PurePosixPath(member.name)
            if member.isdir():
                continue
            if not member.isreg() or path.is_absolute() or '..' in path.parts:
                raise SiteError(f'{ASSET} has {member.name}, which is not a plain file')
            if path.parts[0] != ROOT or len(path.parts) < 2:
                raise SiteError(f'{ASSET} has {member.name} outside {ROOT}/')
            size += member.size
            if size > MAX_BYTES:
                raise SiteError(f'{ASSET} holds more than {MAX_BYTES} bytes')
            files[str(path.relative_to(ROOT))] = tar.extractfile(member).read()
    missing = [name for name in REQUIRED if name not in files]
    if missing:
        raise SiteError(f'{ASSET} has no {", ".join(missing)}')
    if not json.loads(files['release-manifest.json']).get('artifacts'):
        raise SiteError('release-manifest.json lists no wheels')
    return files


def index_of(repository: str, tag: str) -> Dict[str, bytes]:
    """The files of the index that a release carries, checked."""
    with tempfile.TemporaryDirectory() as folder:
        gh('release', 'download', tag, '--repo', repository, '--pattern', ASSET, '--dir', folder)
        archive = Path(folder) / ASSET
        # Signed by the release workflow of this repository, or it is not the index.
        gh('attestation', 'verify', str(archive), '--repo', repository,
           '--signer-workflow', f'{repository}/.github/workflows/release.yml')
        return files_of(archive)


def published_files(repository: str, listed: Optional[str] = None) -> Optional[Dict[str, bytes]]:
    tags = releases(repository, listed)
    if not tags:
        return None
    tags = tags[:1] + [tag for tag in tags[1:] if tag not in UNSIGNED]
    # Alone first: it leaves the signing keys in gh's cache for the others.
    files = index_of(repository, tags[0])
    with ThreadPoolExecutor(max_workers=6) as pool:
        older = list(pool.map(lambda tag: index_of(repository, tag), tags[1:]))
    for tag, index in zip(tags[1:], older):
        own = f'install/{tag}/'
        files.update((name, content) for name, content in index.items() if name.startswith(own))
    print(f'The package index of {tags[0]}, with the installer files of {len(older)} releases '
          f'before it: {len(files)} files', file=sys.stderr)
    return files


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(description='Write the published package index to a folder.')
    parser.add_argument('folder', type=Path, help='a folder that does not exist yet')
    parser.add_argument('--repository', default=os.environ.get('GITHUB_REPOSITORY'))
    parser.add_argument('--release', help='a tag that must be among the published releases')
    options = parser.parse_args(argv)
    if not options.repository:
        parser.error('say which --repository, or set GITHUB_REPOSITORY')
    if options.folder.exists():
        parser.error(f'{options.folder} already exists')
    try:
        files = published_files(options.repository, options.release)
    except (SiteError, OSError, ValueError, tarfile.TarError) as error:
        print(f'published_site.py: {error}', file=sys.stderr)
        return 1
    if files is None:
        print('No published release yet.', file=sys.stderr)
        return 0
    for name, content in files.items():
        target = options.folder / name
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(content)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())

#!/usr/bin/env python3
"""Reuse a native package's published wheels in a release instead of building them again.

A native package (column-atlas-native, mageml-engine) whose version a release already
published, with its source unchanged since (unchanged_sources.py checks that first), ships
the same wheels: the release fetches them from the published manifest, checks their
SHA-256, and qualifies them as it qualifies a new build. Its build jobs, a macOS runner
among them, do not run.

    python3 scripts/release/reuse_wheels.py decide previous-manifest.json
        Prints `column_atlas_native=true|false` and `mageml_engine=true|false`, for
        GITHUB_OUTPUT: true when every platform's wheel of the current version is published.
    python3 scripts/release/reuse_wheels.py fetch previous-manifest.json PROJECT PLATFORM OUT
        Downloads the project's wheel for PLATFORM (linux-x86_64, linux-aarch64, macos-arm64)
        into OUT and checks its SHA-256.
"""

from __future__ import annotations

import hashlib
import json
import sys
import tomllib
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
NATIVE = {
    'column-atlas-native': 'rust/column_atlas/pyproject.toml',
    'mageml-engine': 'packages/mageml-engine/pyproject.toml',
}
# A platform of the release matrix, and the platform tag its wheel carries.
PLATFORMS = {
    'linux-x86_64': 'manylinux_2_28_x86_64',
    'linux-aarch64': 'manylinux_2_28_aarch64',
    'macos-arm64': 'arm64',
}


def version(project: str, root: Path = ROOT) -> str:
    return tomllib.loads((root / NATIVE[project]).read_text())['project']['version']


def wheel(manifest: dict, project: str, release: str, platform: str) -> dict | None:
    """The published wheel of the project's version for the platform, or None."""
    suffix = PLATFORMS[platform]
    for artifact in manifest.get('artifacts', []):
        if artifact['project'] != project or artifact['version'] != release:
            continue
        if not artifact['filename'].endswith('.whl'):
            continue
        if any(tag.endswith(suffix) and (platform != 'macos-arm64' or 'macosx' in tag)
               for tag in artifact.get('tags', [])):
            return artifact
    return None


def reusable(manifest: dict, project: str, root: Path = ROOT) -> bool:
    release = version(project, root)
    return all(wheel(manifest, project, release, p) for p in PLATFORMS)


def fetch(manifest: dict, project: str, platform: str, out: Path) -> Path:
    artifact = wheel(manifest, project, version(project), platform)
    if artifact is None:
        raise SystemExit(f'{project} {version(project)} has no published wheel for {platform}.')
    out.mkdir(parents=True, exist_ok=True)
    target = out / artifact['filename']
    with urllib.request.urlopen(artifact['url'], timeout=300) as response:
        data = response.read()
    digest = hashlib.sha256(data).hexdigest()
    if digest != artifact['sha256']:
        raise SystemExit(f"{artifact['filename']}: SHA-256 {digest}, the manifest says "
                         f"{artifact['sha256']}.")
    target.write_bytes(data)
    return target


def main(argv: list[str]) -> int:
    command, manifest_path = argv[0], argv[1]
    manifest = json.loads(Path(manifest_path).read_text())
    if command == 'decide':
        for project in NATIVE:
            reuse = 'true' if reusable(manifest, project) else 'false'
            print(f"{project.replace('-', '_')}={reuse}")
        return 0
    if command == 'fetch':
        project, platform, out = argv[2], argv[3], Path(argv[4])
        print(f'Reused {fetch(manifest, project, platform, out).name}')
        return 0
    raise SystemExit(f'unknown command {command}; decide or fetch')


if __name__ == '__main__':
    sys.exit(main(sys.argv[1:]))

#!/usr/bin/env python3
"""
Deploys the site to GitHub Pages and waits until the live site is the new one:

    python3 scripts/release/deploy_pages.py --artifact-id 123 --url https://owner.github.io/repo/

GitHub knows a deployment by its build version, and actions/deploy-pages always gives the
commit. A commit that already deployed the site deploys nothing the second time, and the job
passes: a release's commit was on main before its tag, so the package index of 0.9.13 did not
go up. Here the build version also has the run and its attempt, and the job passes only when
the site answers with this build's marker (MARKER, written by --write-marker when the site is
built).

Runs in a job of GitHub Actions with the permissions pages: write and id-token: write. It uses
only the standard library.
"""
import argparse
import json
import os
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Dict, Optional

MARKER = 'deployment.txt'
# Pages caches a page for ten minutes; a deployment usually shows within one.
DEPLOY_SECONDS = 10 * 60
LIVE_SECONDS = 12 * 60
FAILED = ('deployment_failed', 'deployment_content_failed', 'deployment_cancelled',
          'deployment_lost', 'deployment_perms_error')


class DeployError(RuntimeError):
    """The site was not deployed, or the live site is not the new one."""


def build_version(environment: Dict[str, str]) -> str:
    """One for each attempt of each run, also for a commit that deployed before."""
    return '-'.join(
        environment[name] for name in ('GITHUB_SHA', 'GITHUB_RUN_ID', 'GITHUB_RUN_ATTEMPT'))


def request(url: str, token: str = '', body: Optional[Dict] = None) -> bytes:
    headers = {'Cache-Control': 'no-cache', 'User-Agent': 'deploy-pages'}
    if token:
        headers['Authorization'] = f'Bearer {token}'
    data = None
    if body is not None:
        data = json.dumps(body).encode()
        headers['Content-Type'] = 'application/json'
    with urllib.request.urlopen(
            urllib.request.Request(url, data=data, headers=headers), timeout=60) as response:
        return response.read()


def create(environment: Dict[str, str], artifact_id: int, version: str) -> str:
    """Asks for the deployment and returns the address of its status."""
    identity = json.loads(request(
        environment['ACTIONS_ID_TOKEN_REQUEST_URL'],
        environment['ACTIONS_ID_TOKEN_REQUEST_TOKEN']))['value']
    api = (f'{environment["GITHUB_API_URL"]}/repos/{environment["GITHUB_REPOSITORY"]}'
           '/pages/deployments')
    try:
        created = json.loads(request(api, environment['GH_TOKEN'], dict(
            artifact_id=artifact_id, pages_build_version=version, oidc_token=identity)))
    except urllib.error.HTTPError as error:
        raise DeployError(
            f'GitHub refused the deployment ({error.code}): {error.read().decode()[:500]}')
    return f'{api}/{created.get("id") or version}'


def wait_for_deployment(url: str, token: str, every: float = 5) -> None:
    deadline = time.monotonic() + DEPLOY_SECONDS
    status = ''
    while time.monotonic() < deadline:
        try:
            status = json.loads(request(url, token)).get('status') or ''
        except (urllib.error.URLError, TimeoutError) as error:
            # The deployment goes on while its status can't be read.
            status = f'unknown ({error})'
        print(f'Deployment: {status}', flush=True)
        if status == 'succeed':
            return
        if status in FAILED:
            raise DeployError(f'The deployment ended with {status}.')
        time.sleep(every)
    raise DeployError(f'The deployment did not end in {DEPLOY_SECONDS} seconds: {status}.')


def wait_for_site(url: str, version: str, every: float = 10) -> None:
    deadline = time.monotonic() + LIVE_SECONDS
    live = ''
    while time.monotonic() < deadline:
        try:
            live = request(f'{url.rstrip("/")}/{MARKER}').decode().strip()
        except (urllib.error.URLError, TimeoutError) as error:
            live = f'no marker ({error})'
        if live == version:
            print(f'{url} is this build.')
            return
        time.sleep(every)
    raise DeployError(
        f'GitHub says the deployment succeeded, and {url} is still another build: {live}. '
        'Run this job again.')


def main() -> int:
    parser = argparse.ArgumentParser(description='Deploy the site to GitHub Pages.')
    parser.add_argument('--write-marker', type=Path, metavar='FOLDER',
                        help='only write the marker in the built site, and print it')
    parser.add_argument('--version', help='the marker that the site was built with')
    parser.add_argument('--artifact-id', type=int)
    parser.add_argument('--url', help='the address of the site')
    args = parser.parse_args()
    if args.write_marker:
        version = build_version(dict(os.environ))
        (args.write_marker / MARKER).write_text(version + '\n')
        print(version)
        return 0
    if not (args.artifact_id and args.url and args.version):
        parser.error('--artifact-id, --url and --version are required')
    environment = dict(os.environ)
    try:
        # The build's own: a deploy job that runs again deploys the same files.
        status = create(environment, args.artifact_id, build_version(environment))
        wait_for_deployment(status, environment['GH_TOKEN'])
        wait_for_site(args.url, args.version)
    except DeployError as error:
        print(f'::error::{error}')
        return 1
    return 0


if __name__ == '__main__':
    sys.exit(main())

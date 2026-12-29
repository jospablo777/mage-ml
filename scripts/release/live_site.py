#!/usr/bin/env python3
"""
Tells whether the live site is the build that was just deployed:

    python3 scripts/release/live_site.py mark <folder of the built site>
    python3 scripts/release/live_site.py wait <address> <mark> [--seconds 300]

GitHub Pages once reported the deployment of a release as a success and kept serving the build
before it, so the package index of 0.9.13 was missing and every job was green. `mark` writes
the run and its attempt in the site (deployment.txt) and prints them. `wait` ends when the live
site has that mark, and fails when it doesn't in time. It uses only the standard library.
"""
import argparse
import os
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

MARK = 'deployment.txt'


def mark(folder: Path) -> str:
    """One for each attempt of each run: a commit can deploy the site more than once."""
    text = '-'.join(
        os.environ[name] for name in ('GITHUB_SHA', 'GITHUB_RUN_ID', 'GITHUB_RUN_ATTEMPT'))
    (folder / MARK).write_text(text + '\n')
    return text


def read(address: str) -> str:
    """The live site's mark, or why there is none."""
    # Pages keeps a page for ten minutes, also the answer that a file is not there.
    url = f'{address.rstrip("/")}/{MARK}?at={time.time_ns()}'
    request = urllib.request.Request(url, headers={'Cache-Control': 'no-cache'})
    try:
        with urllib.request.urlopen(request, timeout=30) as response:
            return response.read(200).decode(errors='replace').strip()
    except (urllib.error.URLError, TimeoutError) as error:
        return f'no mark ({error})'


def wait(address: str, expected: str, seconds: float, every: float = 10) -> bool:
    deadline = time.monotonic() + seconds
    while True:
        live = read(address)
        if live == expected:
            print(f'{address} is this build.')
            return True
        if time.monotonic() >= deadline:
            print(f'::error::The deployment ended {seconds:g} seconds ago and {address} is '
                  f'still another build: {live}')
            return False
        time.sleep(every)


def main() -> int:
    parser = argparse.ArgumentParser(description='Check that the live site is this build.')
    commands = parser.add_subparsers(dest='command', required=True)
    command = commands.add_parser('mark', help='write the mark in a built site and print it')
    command.add_argument('folder', type=Path)
    command = commands.add_parser('wait', help='wait until the live site has a mark')
    command.add_argument('address')
    command.add_argument('mark')
    command.add_argument('--seconds', type=float, default=300)
    args = parser.parse_args()
    if args.command == 'mark':
        print(mark(args.folder))
        return 0
    return 0 if wait(args.address, args.mark, args.seconds) else 1


if __name__ == '__main__':
    sys.exit(main())

"""
The published package index, read from the newest release and not from the live site: an error
of the site passed for "no release yet", and the next index would have lost the older versions.
"""
from __future__ import annotations

import importlib.util
import io
import json
import os
import subprocess
import sys
import tarfile
import tempfile
import unittest
import unittest.mock
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
SCRIPT = ROOT / 'scripts/release/published_site.py'
SPEC = importlib.util.spec_from_file_location('published_site', SCRIPT)
assert SPEC is not None and SPEC.loader is not None
published_site = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(published_site)

INDEX = {
    'site/release-manifest.json': json.dumps({'artifacts': [{'project': 'mage-ml'}]}),
    'site/simple/index.html': '<a href="mage-ml/">mage-ml</a>',
    'site/SHA256SUMS': 'abc  mage_ml.whl\n',
    'site/install/v1.1.0/base.txt': 'mage-ml==1.1.0\n',
}
# A gh that answers from the folder GH_ANSWERS and writes down what it was asked.
GH = '''
import os, pathlib, shutil, sys
answers = pathlib.Path(os.environ['GH_ANSWERS'])
args = sys.argv[1:]
with open(answers / 'asked', 'a') as asked:
    print(' '.join(args), file=asked)
if (answers / ('once-' + args[0])).exists():
    (answers / ('once-' + args[0])).unlink()
    sys.exit('gh: the verifier is not available')
if (answers / ('no-' + args[0])).exists():
    sys.exit('gh: HTTP 429: too many requests')
if args[0] == 'api':
    print((answers / 'releases.json').read_text())
elif args[:2] == ['release', 'download']:
    shutil.copy(answers / (args[2] + '.tar.gz'), pathlib.Path(args[-1]) / 'release-site.tar.gz')
'''


def release(tag, published_at, draft=False, assets=('release-site.tar.gz',)):
    return {'tag_name': tag, 'published_at': published_at, 'draft': draft,
            'assets': [{'name': name} for name in assets]}


def archive(path: Path, files, link: str = '') -> None:
    with tarfile.open(path, 'w:gz') as tar:
        for name, text in files.items():
            member = tarfile.TarInfo(name)
            member.size = len(text.encode())
            tar.addfile(member, io.BytesIO(text.encode()))
        if link:
            member = tarfile.TarInfo(link)
            member.type, member.linkname = tarfile.SYMTYPE, '/etc/passwd'
            tar.addfile(member)


class PublishedSiteTest(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.answers = Path(folder.name) / 'answers'
        self.answers.mkdir()
        command = Path(folder.name) / 'bin' / 'gh'
        command.parent.mkdir()
        (command.parent / 'gh.py').write_text(GH)
        command.write_text(f'#!/bin/sh\nexec "{sys.executable}" "{command}.py" "$@"\n')
        command.chmod(0o755)
        self.out = Path(folder.name) / 'index'
        # Nothing else on the PATH: the real gh is out of reach.
        self.env = {**os.environ, 'PATH': str(command.parent), 'GH_ANSWERS': str(self.answers),
                    'GITHUB_REPOSITORY': 'someone/project'}

    def releases(self, *releases):
        # Two pages, as gh api --paginate --slurp gives them.
        half = len(releases) // 2
        (self.answers / 'releases.json').write_text(
            json.dumps([list(releases[:half]), list(releases[half:])]))

    def read(self, *args):
        return subprocess.run([sys.executable, str(SCRIPT), str(self.out), *args],
                              env=self.env, capture_output=True, text=True)

    def test_it_is_the_index_of_the_release_published_last(self):
        self.releases(
            release('v1.2.0', '2026-01-01T00:00:00Z'),
            # A patch of an older line, published after it: its index lists both.
            release('v1.1.1', '2026-01-05T00:00:00Z'),
            release('v1.3.0', None, draft=True),
            # Before the archives were signed.
            release('v0.4.0', '2025-01-01T00:00:00Z'),
            release('v0.0.1', '2026-01-09T00:00:00Z', assets=('notes.txt',)),
        )
        archive(self.answers / 'v1.1.1.tar.gz', INDEX)
        archive(self.answers / 'v1.2.0.tar.gz', {
            **{name: 'older' for name in INDEX},
            'site/release-manifest.json': INDEX['site/release-manifest.json'],
            'site/install/v1.2.0/base.txt': 'mage-ml==1.2.0\n',
        })
        done = self.read()
        self.assertEqual(done.returncode, 0, done.stderr)
        files = {p.relative_to(self.out).as_posix(): p.read_text()
                 for p in self.out.rglob('*') if p.is_file()}
        # With the installer files of the releases before it: builds are pinned to them.
        self.assertEqual(files, {
            **{name[len('site/'):]: text for name, text in INDEX.items()},
            'install/v1.2.0/base.txt': 'mage-ml==1.2.0\n',
        })
        asked = (self.answers / 'asked').read_text()
        self.assertRegex(asked, (
            r'attestation verify \S+/release-site.tar.gz --repo someone/project '
            r'--signer-workflow someone/project/.github/workflows/release.yml'))

    def test_no_release_yet_is_not_an_error_and_a_failed_answer_is(self):
        self.releases()
        done = self.read()
        self.assertEqual(done.returncode, 0, done.stderr)
        self.assertFalse(self.out.exists())
        for step in ('api', 'release', 'attestation'):
            with self.subTest(step=step):
                self.releases(release('v1.0.0', '2026-01-01T00:00:00Z'))
                archive(self.answers / 'v1.0.0.tar.gz', INDEX)
                broken = self.answers / f'no-{step}'
                broken.touch()
                done = self.read()
                broken.unlink()
                self.assertEqual(done.returncode, 1, done.stdout)
                self.assertIn('429', done.stderr)
                self.assertFalse(self.out.exists())

    def test_a_call_that_fails_once_is_made_again(self):
        self.releases(release('v1.0.0', '2026-01-01T00:00:00Z'))
        archive(self.answers / 'v1.0.0.tar.gz', INDEX)
        for step in ('api', 'release', 'attestation'):
            (self.answers / f'once-{step}').touch()
        done = self.read()
        self.assertEqual(done.returncode, 0, done.stderr)
        self.assertTrue((self.out / 'simple/index.html').exists())

    def test_an_archive_that_is_not_an_index_is_refused(self):
        self.releases(release('v1.0.0', '2026-01-01T00:00:00Z'))
        without = {k: v for k, v in INDEX.items() if 'manifest' not in k}
        cases = {
            'no release-manifest.json': (without, ''),
            'lists no wheels': ({**INDEX, 'site/release-manifest.json': '{"artifacts": []}'}, ''),
            'not a plain file': (INDEX, 'site/simple/other'),
            'outside site/': ({**INDEX, 'evil/index.html': ''}, ''),
            '../up.html, which': ({**INDEX, 'site/../../up.html': ''}, ''),
        }
        for message, (files, link) in cases.items():
            with self.subTest(message=message):
                archive(self.answers / 'v1.0.0.tar.gz', files, link)
                done = self.read()
                self.assertEqual(done.returncode, 1)
                self.assertIn(message, done.stderr)
                self.assertFalse(self.out.exists())

    def test_a_release_published_just_now_is_waited_for(self):
        waits = []
        lists = [[release('v1.0.0', '2026-01-01T00:00:00Z')],
                 [release('v1.0.0', '2026-01-01T00:00:00Z'),
                  release('v1.1.0', '2026-01-02T00:00:00Z')]]

        def answer(*args):
            return json.dumps([lists[min(len(waits), 1)]])

        with unittest.mock.patch.object(published_site, 'gh', answer), \
                unittest.mock.patch.object(published_site.time, 'sleep', waits.append):
            self.assertEqual(published_site.releases('someone/project', 'v1.1.0'),
                             ['v1.1.0', 'v1.0.0'])
            self.assertEqual(len(waits), 1)
            # One that was published before the newest is there: the newest is what goes up.
            self.assertEqual(published_site.releases('someone/project', 'v1.0.0'),
                             ['v1.1.0', 'v1.0.0'])
            with unittest.mock.patch.object(published_site, 'WAIT_SECONDS', -1), \
                    self.assertRaisesRegex(published_site.SiteError, 'v9.9.9 is not a published'):
                published_site.releases('someone/project', 'v9.9.9')


if __name__ == '__main__':
    unittest.main()

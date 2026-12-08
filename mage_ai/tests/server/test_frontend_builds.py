"""
The two committed frontend builds, frontend_dist (yarn export_prod) and the base path
template (yarn export_prod_base_path), are built from the current frontend sources. Each
records the digest of the sources it was built from (scripts/export.js); a change rebuilt
into one build only, or not rebuilt at all, shipped old pages (I-455).
"""
import hashlib
import re
import subprocess
import unittest
from pathlib import Path

SERVER = Path(__file__).resolve().parents[2] / 'server'
FRONTEND = SERVER.parent / 'frontend'
# As NOT_BUILT in mage_ai/frontend/scripts/export.js.
NOT_BUILT = [r'^tests/', r'\.md$', r'^playwright[^/]*$', r'^\.storybook/', r'\.stories\.tsx?$']


def source_digest() -> str:
    """sha256 over "path\\0sha256(content)\\n" for each source file, sorted by path."""
    listed = subprocess.run(
        ['git', 'ls-files', '-z', '--cached', '--others', '--exclude-standard', '--', '.'],
        cwd=FRONTEND, capture_output=True, check=True,
    ).stdout.decode().split('\0')
    files = sorted(
        name for name in listed
        if name and not any(re.search(p, name) for p in NOT_BUILT)
        and (FRONTEND / name).is_file()
    )
    digest = hashlib.sha256()
    for name in files:
        content = hashlib.sha256((FRONTEND / name).read_bytes()).hexdigest()
        digest.update(f'{name}\0{content}\n'.encode())
    return digest.hexdigest()


class FrontendBuildsTest(unittest.TestCase):
    def test_both_builds_come_from_the_current_sources(self):
        current = source_digest()
        for build in ('frontend_dist', 'frontend_dist_base_path_template'):
            recorded = (SERVER / build / 'source-digest.txt').read_text().strip()
            self.assertEqual(
                recorded, current,
                f'{build} was built from other sources: cd mage_ai/frontend && '
                'yarn export_prod && yarn export_prod_base_path',
            )


class NoBuildMachinePathsTest(unittest.TestCase):
    def test_the_builds_do_not_hold_the_build_machines_folders(self):
        # Webpack wrote import.meta.url as the module's absolute file URL: the builder's
        # folders, user name included, shipped in every installed MageML (I-999).
        own = FRONTEND.resolve().as_uri()
        markers = (own, 'file:///Users/', 'file:///home/', 'file:///C:/')
        found = []
        for build in ('frontend_dist', 'frontend_dist_base_path_template'):
            for path in (SERVER / build).rglob('*'):
                if path.suffix not in ('.js', '.html', '.css', '.json', '.map', '.txt'):
                    continue
                text = path.read_text(encoding='utf-8', errors='replace')
                found += [f'{path.relative_to(SERVER)}: {m}' for m in markers if m in text]
        self.assertEqual(found, [], 'rebuild with yarn export_prod && yarn export_prod_base_path')


class DigestWithoutGitTest(unittest.TestCase):
    def test_the_digest_is_made_where_git_is_not(self):
        # The image's frontend stage has no git: the build stopped with
        # "spawnSync git ENOENT" (I-620). Only node on PATH.
        import os
        import shutil
        import tempfile

        node = shutil.which('node')
        if node is None:
            self.skipTest('needs node')
        folder = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, folder, True)
        os.symlink(node, os.path.join(folder, 'node'))
        printed = subprocess.run(
            [node, 'scripts/export.js', '--digest'], cwd=FRONTEND, capture_output=True,
            text=True, timeout=120, env=dict(os.environ, PATH=folder),
        )
        self.assertEqual(printed.returncode, 0, printed.stderr)
        self.assertRegex(printed.stdout.strip(), r'^[0-9a-f]{64}$')


class PageRoutesTest(unittest.TestCase):
    """
    Every page of the build has a route in the server: a page without one sent people to
    the pipelines list (the Incidents page, before its route).
    """

    def test_every_top_level_page_is_served(self):
        text = (SERVER / 'server.py').read_text()
        routes = set(re.findall(r"\(r'(/[^'(]*?)(?:/\(\.\*\))?', \w*PageHandler\)", text))
        pages = sorted(
            f'/{page.stem}' for page in (SERVER / 'frontend_dist').glob('*.html')
            if page.stem not in ('index', '404') and '[' not in page.stem
        )
        self.assertTrue(pages)
        missing = [page for page in pages if page not in routes]
        self.assertEqual(missing, [], 'add them to make_app as MainPageHandler routes')

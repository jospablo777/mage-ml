"""The web interface's files, as uv installs them: copied, or linked into its cache."""
import os
import tempfile
from pathlib import Path

import tornado.web
from tornado.testing import AsyncHTTPTestCase

from mage_ai.server.static.files import StaticFileHandler, package_files


class LinkedPackageTest(AsyncHTTPTestCase):
    def get_app(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        root = Path(folder.name)
        cache, package = root / 'cache' / 'dist', root / 'site-packages' / 'dist'
        for name in ('index.html', 'favicon.ico', '_next/static/chunks/main.js'):
            (cache / name).parent.mkdir(parents=True, exist_ok=True)
            (cache / name).write_text(name)
            (package / name).parent.mkdir(parents=True, exist_ok=True)
            os.symlink(cache / name, package / name)
        (package / '_next/static/real.js').write_text('real')
        (root / 'secret').write_text('secret')
        os.symlink(root / 'secret', package / '_next/static/escape.js')
        return tornado.web.Application([
            (r'/_next/static/(.*)', StaticFileHandler,
             package_files(str(package), '_next', 'static')),
            (r'/(favicon.ico)', StaticFileHandler, package_files(str(package))),
        ])

    def test_linked_and_copied_files_are_served(self):
        for path, body in (('/_next/static/chunks/main.js', b'_next/static/chunks/main.js'),
                           ('/_next/static/real.js', b'real'), ('/favicon.ico', b'favicon.ico')):
            with self.subTest(path=path):
                answer = self.fetch(path)
                self.assertEqual((answer.code, answer.body), (200, body))

    def test_a_link_to_anywhere_else_is_refused(self):
        self.assertEqual(self.fetch('/_next/static/escape.js').code, 403)
        self.assertIn(self.fetch('/_next/static/..%2f..%2f..%2f..%2fsecret').code, (403, 404))

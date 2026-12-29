"""
The website's deployment checks the live site: GitHub Pages reported the one of 0.9.13 as a
success and went on serving the build before it, without the new package index.
"""
import importlib.util
import os
import tempfile
import threading
import unittest
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from unittest.mock import patch

import yaml

ROOT = Path(__file__).resolve().parents[3]
spec = importlib.util.spec_from_file_location(
    'live_site', ROOT / 'scripts' / 'release' / 'live_site.py')
live_site = importlib.util.module_from_spec(spec)
spec.loader.exec_module(live_site)


class LiveSiteTest(unittest.TestCase):
    def site(self, *answers) -> str:
        """A site that gives these marks one after another, and then the last one; None is a
        site without the file."""
        answers = list(answers)

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_GET(self):
                answer = answers.pop(0) if len(answers) > 1 else answers[0]
                known = self.path.startswith('/mage-ml/deployment.txt?')
                self.send_response(200 if known and answer else 404)
                self.end_headers()
                self.wfile.write((answer or 'not found').encode())

        server = HTTPServer(('127.0.0.1', 0), Handler)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        return f'http://127.0.0.1:{server.server_port}/mage-ml/'

    def test_it_waits_until_the_site_is_the_new_build(self):
        self.assertTrue(live_site.wait(self.site(None, 'old\n', 'new\n'), 'new', 10, every=0.01))

    def test_a_site_that_stays_at_the_build_before_fails(self):
        self.assertFalse(live_site.wait(self.site('old\n'), 'new', 0.1, every=0.01))
        self.assertFalse(live_site.wait(self.site(None), 'new', 0.1, every=0.01))

    def test_each_attempt_of_a_run_has_its_own_mark(self):
        run = dict(GITHUB_SHA='efd13fc', GITHUB_RUN_ID='7')
        with tempfile.TemporaryDirectory() as folder:
            marks = set()
            for attempt in ('1', '2'):
                with patch.dict(os.environ, run, GITHUB_RUN_ATTEMPT=attempt):
                    marks.add(live_site.mark(Path(folder)))
                self.assertIn(Path(folder, 'deployment.txt').read_text().strip(), marks)
        self.assertEqual(marks, {'efd13fc-7-1', 'efd13fc-7-2'})

    def test_the_deployment_ends_with_the_check(self):
        workflow = yaml.safe_load((ROOT / '.github' / 'workflows' / 'website.yml').read_text())
        steps = workflow['jobs']['deploy']['steps']
        first, again = [
            i for i, step in enumerate(steps) if 'deploy-pages' in step.get('uses', '')]
        self.assertIn('live_site.py wait', steps[first + 1]['run'])
        self.assertTrue(steps[first + 1]['continue-on-error'])
        self.assertEqual(steps[again]['if'], "steps.live.outcome == 'failure'")
        self.assertEqual(again + 1, len(steps) - 1)
        self.assertIn('live_site.py wait', steps[-1]['run'])
        self.assertNotIn('continue-on-error', steps[-1])


if __name__ == '__main__':
    unittest.main()

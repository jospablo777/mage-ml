"""
The website's deployment: a second one of the same commit was a success that changed nothing,
so the package index of 0.9.13 did not go up with its release.
"""
import importlib.util
import json
import threading
import unittest
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[3]
spec = importlib.util.spec_from_file_location(
    'deploy_pages', ROOT / 'scripts' / 'release' / 'deploy_pages.py')
deploy_pages = importlib.util.module_from_spec(spec)
spec.loader.exec_module(deploy_pages)


class GitHub(HTTPServer):
    """What the job talks to: the identity token, the Pages API and the site. As the real one,
    it changes the site only for a build version it has not deployed."""

    def __init__(self):
        super().__init__(('127.0.0.1', 0), Handler)
        self.url = f'http://127.0.0.1:{self.server_port}'
        self.deployed = {}
        self.artifacts = {}
        self.live = ''
        self.statuses = []


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def answer(self, body, code=200):
        self.send_response(code)
        self.end_headers()
        self.wfile.write(body if isinstance(body, bytes) else json.dumps(body).encode())

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers['Content-Length'])))
        assert body['oidc_token'] == 'identity', body
        if body['artifact_id'] not in self.server.artifacts:
            return self.answer(dict(message='no such artifact'), 404)
        version = body['pages_build_version']
        if version not in self.server.deployed:
            self.server.deployed[version] = body['artifact_id']
            self.server.live = self.server.artifacts[body['artifact_id']]
        self.answer(dict(id=version))

    def do_GET(self):
        if self.path == '/identity':
            return self.answer(dict(value='identity'))
        if self.path.startswith('/repos/'):
            statuses = self.server.statuses
            return self.answer(dict(status=statuses.pop(0) if statuses else 'succeed'))
        if self.path == '/site/deployment.txt' and self.server.live:
            return self.answer(self.server.live.encode())
        self.answer(b'', 404)


class DeployPagesTest(unittest.TestCase):
    def setUp(self):
        self.github = GitHub()
        threading.Thread(target=self.github.serve_forever, daemon=True).start()
        self.addCleanup(self.github.server_close)
        self.addCleanup(self.github.shutdown)
        for name, value in dict(DEPLOY_SECONDS=2, LIVE_SECONDS=0.3).items():
            patcher = patch.object(deploy_pages, name, value)
            patcher.start()
            self.addCleanup(patcher.stop)

    def environment(self, run: str, attempt: str = '1'):
        return dict(
            GITHUB_SHA='efd13fc', GITHUB_RUN_ID=run, GITHUB_RUN_ATTEMPT=attempt, GH_TOKEN='t',
            GITHUB_API_URL=self.github.url, GITHUB_REPOSITORY='owner/repo',
            ACTIONS_ID_TOKEN_REQUEST_URL=f'{self.github.url}/identity',
            ACTIONS_ID_TOKEN_REQUEST_TOKEN='t')

    def deploy(self, environment, artifact_id: int, marker: str):
        self.github.artifacts[artifact_id] = marker
        status = deploy_pages.create(
            environment, artifact_id, deploy_pages.build_version(environment))
        deploy_pages.wait_for_deployment(status, 't', every=0.01)
        deploy_pages.wait_for_site(f'{self.github.url}/site/', marker, every=0.01)

    def test_a_commit_that_deployed_the_site_deploys_it_again(self):
        self.deploy(self.environment('1'), 11, 'main')
        self.deploy(self.environment('2'), 12, 'release')
        self.assertEqual(self.github.live, 'release')
        # A deploy job that runs again.
        self.deploy(self.environment('2', '2'), 12, 'release')

    def test_a_success_that_did_not_change_the_site_fails(self):
        self.deploy(self.environment('1'), 11, 'main')
        with self.assertRaisesRegex(deploy_pages.DeployError, 'still another build: main'):
            self.deploy(self.environment('1'), 12, 'release')

    def test_a_failed_deployment_and_a_refused_one_say_why(self):
        self.github.statuses = ['deployment_in_progress', 'deployment_content_failed']
        with self.assertRaisesRegex(deploy_pages.DeployError, 'deployment_content_failed'):
            self.deploy(self.environment('1'), 11, 'main')
        with self.assertRaisesRegex(deploy_pages.DeployError, r'\(404\).*no such artifact'):
            deploy_pages.create(self.environment('2'), 99, 'x')

    def test_the_website_deploys_with_it(self):
        workflow = (ROOT / '.github' / 'workflows' / 'website.yml').read_text()
        self.assertIn('scripts/release/deploy_pages.py --artifact-id', workflow)
        self.assertNotIn('uses: actions/deploy-pages', workflow)


if __name__ == '__main__':
    unittest.main()

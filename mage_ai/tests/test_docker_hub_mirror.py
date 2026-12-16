"""
scripts/ci/docker_hub_mirror.py: the runners pull Docker Hub's images through Google's
mirror of it first, and from Docker Hub when the mirror fails. Docker Hub answered the
runners with 429 and 401 and failed ten jobs whose tests never ran (run 49895305208).
"""
import importlib.util
import json
import unittest
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]
SPEC = importlib.util.spec_from_file_location(
    'docker_hub_mirror', ROOT / 'scripts' / 'ci' / 'docker_hub_mirror.py',
)
docker_hub_mirror = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(docker_hub_mirror)

MIRROR = 'https://mirror.gcr.io'
# The jobs that pull Docker Hub's images: service databases, the integration groups'
# services, and the exported stream's base images.
PULLING_JOBS = ('rust', 'stream_export_image', 'integration')


class MergedTest(unittest.TestCase):
    def test_a_missing_or_empty_configuration_gets_only_the_mirror(self):
        for text in ('', '  \n'):
            with self.subTest(text=text):
                self.assertEqual(json.loads(docker_hub_mirror.merged(text, MIRROR)),
                                 {'registry-mirrors': [MIRROR]})

    def test_the_runner_settings_stay(self):
        runner = {'exec-opts': ['native.cgroupdriver=cgroupfs'], 'cgroup-parent': '/actions_job'}
        merged = json.loads(docker_hub_mirror.merged(json.dumps(runner), MIRROR))

        self.assertEqual(merged, {**runner, 'registry-mirrors': [MIRROR]})

    def test_the_mirror_comes_first_once(self):
        text = json.dumps({'registry-mirrors': ['https://other.example', MIRROR]})

        self.assertEqual(json.loads(docker_hub_mirror.merged(text, MIRROR))['registry-mirrors'],
                         [MIRROR, 'https://other.example'])

    def test_a_configuration_that_has_it_is_unchanged(self):
        text = json.dumps({'registry-mirrors': [MIRROR]}, indent=2) + '\n'

        self.assertEqual(docker_hub_mirror.merged(text, MIRROR), text)


class WorkflowTest(unittest.TestCase):
    def setUp(self):
        text = (ROOT / '.github/workflows/build_and_test.yml').read_text(encoding='utf-8')
        self.jobs = yaml.safe_load(text)['jobs']

    def test_no_job_pulls_before_its_steps(self):
        # A service container is pulled before the first step, so before the mirror is set.
        for name, job in self.jobs.items():
            with self.subTest(job=name):
                self.assertNotIn('services', job)

    def test_each_pulling_job_sets_the_mirror_before_it_pulls(self):
        pulls = ('docker run', 'docker build', 'docker pull', 'integration_tests up')
        for name in PULLING_JOBS:
            with self.subTest(job=name):
                runs = [step.get('run') or '' for step in self.jobs[name]['steps']]
                mirror = next(i for i, run in enumerate(runs) if 'docker_hub_mirror.py' in run)
                first_pull = next(i for i, run in enumerate(runs)
                                  if any(pull in run for pull in pulls))
                self.assertLess(mirror, first_pull)

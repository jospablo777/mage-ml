"""
The Settings page's Disk use (`/api/storages/default`): what MageML keeps and what can go,
and cleaning it, as `mage storage` does; admins only.
"""
import asyncio
import json
import os
import shutil
import tempfile
import time
from pathlib import Path
from unittest.mock import patch

from mage_ai.api.errors import ApiError
from mage_ai.api.resources.StorageResource import StorageResource
from mage_ai.tests.base_test import TestCase


def touch(path: Path, days_old: float = 0, size: int = 10) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(b'x' * size)
    moment = time.time() - days_old * 86400
    os.utime(path, (moment, moment))
    return path


class StorageResourceTest(TestCase):
    def setUp(self):
        super().setUp()
        self.root = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.root, True)
        self.target = self.root / 'rust' / 'target'
        self.envs = self.root / 'environments'
        for key, value in (('MAGE_RUST_TARGET_DIR', str(self.target)),
                           ('MAGE_ENVIRONMENTS_DIR', str(self.envs))):
            patcher = patch.dict(os.environ, {key: value})
            patcher.start()
            self.addCleanup(patcher.stop)
        repo = patch('mage_ai.api.resources.StorageResource.get_repo_path',
                     return_value=self.repo_path)
        repo.start()
        self.addCleanup(repo.stop)

    def test_the_areas_and_cleaning_what_can_go(self):
        old = touch(self.target / 'release' / 'block_old_1a2b', days_old=30, size=8192)
        touch(self.envs / ('b' * 24) / 'lib' / 'x.py')
        (self.envs / ('b' * 24) / 'mage-environment.json').write_text(
            json.dumps(dict(worker='gone', source=str(self.root / 'nowhere'))))
        model = asyncio.run(StorageResource.member('default', None, query={})).model
        areas = {a['key']: a for a in model['areas']}
        self.assertIn('project_triggers', areas)
        self.assertGreaterEqual(areas['rust_builds']['removable_bytes'], 8192)
        self.assertEqual(areas['environments']['items'][0]['name'], 'gone')
        resource = asyncio.run(StorageResource.member('default', None, query={}))
        asyncio.run(resource.update(dict(action='clean', areas=['rust_builds'])))
        self.assertFalse(old.exists())
        self.assertTrue((self.envs / ('b' * 24)).exists(), 'only the area asked for')
        self.assertEqual(resource.model['result']['removed'][0]['name'],
                         'release/block_old_1a2b')

    def test_wrong_requests_say_what_is_expected(self):
        with self.assertRaises(ApiError):
            asyncio.run(StorageResource.member('default', None, query={'older_than': ['x']}))
        resource = asyncio.run(StorageResource.member('default', None, query={}))
        for payload in (dict(action='drop'), dict(action='clean', areas=['nope'])):
            with self.assertRaises(ApiError):
                asyncio.run(resource.update(payload))
        with self.assertRaises(ApiError):
            asyncio.run(StorageResource.member('other', None))

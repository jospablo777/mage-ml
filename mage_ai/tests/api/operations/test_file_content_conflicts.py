"""
Two file editors on one file (two browsers, two users): the second to save wrote the text it
had opened over the first one's edit (I-885). The file editor sends the text its edit started
from; the server refuses a save over a file changed since.
"""
import os
import urllib.parse

from mage_ai.api.operations import constants
from mage_ai.tests.api.operations.test_base import BaseApiTestCase

OPENED = 'host: db\n'


class FileContentConflictsTest(BaseApiTestCase):
    def setUp(self):
        super().setUp()
        self.name = f'conflict_{self.faker.unique.pyint()}.yaml'
        self.path = os.path.join(self.repo_path, self.name)
        with open(self.path, 'w', encoding='utf-8') as file:
            file.write(OPENED)

    def tearDown(self):
        if os.path.exists(self.path):
            os.remove(self.path)
        super().tearDown()

    async def save(self, content, **extra):
        response = await self.build_operation(
            action=constants.UPDATE,
            pk=urllib.parse.quote(self.name),
            payload=dict(file_content=dict(content=content, **extra)),
            resource='file_contents',
        ).execute()
        return (response.get('error') or {}), self.read()

    def read(self):
        with open(self.path, encoding='utf-8') as file:
            return file.read()

    async def test_a_save_over_a_change_made_since_is_refused(self):
        error, text = await self.save('host: a\n', content_base=OPENED)
        self.assertEqual((error, text), ({}, 'host: a\n'))
        error, text = await self.save('host: b\n', content_base=OPENED)
        self.assertEqual(error.get('code'), 409, error)
        self.assertEqual(error.get('type'), 'content_conflict')
        self.assertIn('changed since this editor opened it', error.get('message'))
        self.assertEqual(text, 'host: a\n')

    async def test_saves_from_the_saved_text_and_without_a_base_go_through(self):
        await self.save('host: a\n', content_base=OPENED)
        error, text = await self.save('host: c\n', content_base='host: a\n')
        self.assertEqual((error, text), ({}, 'host: c\n'))
        # The same edit twice, and an older client without a base.
        error, text = await self.save('host: c\n', content_base=OPENED)
        self.assertEqual((error, text), ({}, 'host: c\n'))
        error, text = await self.save('host: d\n')
        self.assertEqual((error, text), ({}, 'host: d\n'))

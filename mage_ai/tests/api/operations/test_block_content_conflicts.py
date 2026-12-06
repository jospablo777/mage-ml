"""
Two editors of one pipeline (two browsers, two users, two tabs): a save sent every block's
code, so the second editor to save wrote back the code it had opened over the first one's
edit, in any block, and autosave did it without a click (I-875). The editor now sends the
code its edit started from; the server refuses a save over a change made since.
"""
from mage_ai.api.operations import constants
from mage_ai.data_preparation.models.errors import BlockContentConflictError
from mage_ai.data_preparation.models.pipeline import Pipeline
from mage_ai.tests.api.operations.test_base import BaseApiTestCase
from mage_ai.tests.factory import create_pipeline_with_blocks

OPENED = 'x = 1\n'


class BlockContentConflictsTest(BaseApiTestCase):
    def setUp(self):
        super().setUp()
        self.pipeline, blocks = create_pipeline_with_blocks(
            self.faker.unique.name(), self.repo_path, return_blocks=True)
        self.first, self.second = blocks[0], blocks[1]
        for block in (self.first, self.second):
            block.update_content(OPENED)

    def contents(self):
        pipeline = Pipeline.get(self.pipeline.uuid)
        return [pipeline.get_block(b.uuid).content for b in (self.first, self.second)]

    async def save(self, *blocks):
        pipeline = Pipeline.get(self.pipeline.uuid)
        await pipeline.update(dict(blocks=list(blocks)), update_content=True)

    async def test_a_save_over_a_change_made_since_is_refused_and_writes_nothing(self):
        # Browser A saves its edit of the first block.
        await self.save(dict(uuid=self.first.uuid, content='x = 2\n', content_base=OPENED))
        # Browser B opened both blocks before; it edited the second one and still holds
        # the first one's code as it was.
        with self.assertRaises(BlockContentConflictError) as raised:
            await self.save(
                dict(uuid=self.first.uuid, content='x = 3\n', content_base=OPENED),
                dict(uuid=self.second.uuid, content='y = 1\n', content_base=OPENED),
            )
        self.assertEqual(raised.exception.block_uuids, [self.first.uuid])
        self.assertIn('Nothing was saved', str(raised.exception))
        self.assertEqual(self.contents(), ['x = 2\n', OPENED])

    async def test_blocks_left_alone_are_not_sent_and_not_written(self):
        await self.save(dict(uuid=self.first.uuid, content='x = 2\n', content_base=OPENED))
        # B saves only the block it edited: the first block's new code stays.
        await self.save(dict(uuid=self.second.uuid, content='y = 1\n', content_base=OPENED))
        self.assertEqual(self.contents(), ['x = 2\n', 'y = 1\n'])

    async def test_the_same_edit_twice_and_saves_after_a_save_go_through(self):
        await self.save(dict(uuid=self.first.uuid, content='x = 2\n', content_base=OPENED))
        await self.save(dict(uuid=self.first.uuid, content='x = 2\n', content_base=OPENED))
        await self.save(dict(uuid=self.first.uuid, content='x = 4\n', content_base='x = 2\n'))
        self.assertEqual(self.contents(), ['x = 4\n', OPENED])

    async def test_a_save_without_a_base_writes_as_before(self):
        """Clients that send no base (the API, older editors) are not refused."""
        await self.save(dict(uuid=self.first.uuid, content='x = 2\n', content_base=OPENED))
        await self.save(dict(uuid=self.first.uuid, content='x = 5\n'))
        self.assertEqual(self.contents(), ['x = 5\n', OPENED])

    async def test_the_api_answers_409_naming_the_block(self):
        await self.save(dict(uuid=self.first.uuid, content='x = 2\n', content_base=OPENED))
        response = await self.build_operation(
            action=constants.UPDATE,
            pk=self.pipeline.uuid,
            payload=dict(pipeline=dict(blocks=[
                dict(uuid=self.first.uuid, content='x = 3\n', content_base=OPENED),
            ])),
            query=dict(update_content=[True]),
            resource='pipelines',
        ).execute()
        error = response.get('error') or {}
        self.assertEqual(error.get('code'), 409, response)
        self.assertEqual(error.get('type'), 'content_conflict')
        self.assertIn(self.first.uuid, error.get('message'))
        self.assertEqual(self.contents(), ['x = 2\n', OPENED])

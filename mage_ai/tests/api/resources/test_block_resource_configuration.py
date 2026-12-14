"""Block settings saved through the API: an integration pipeline transformer's records
per call, and trigger rules."""
from mage_ai.api.operations.base import BaseOperation
from mage_ai.api.operations.constants import OperationType
from mage_ai.data_preparation.models.block import Block
from mage_ai.data_preparation.models.constants import PipelineType
from mage_ai.data_preparation.models.pipeline import Pipeline
from mage_ai.tests.base_test import AsyncDBTestCase
from mage_ai.tests.factory import create_user


class RecordsPerCallTest(AsyncDBTestCase):
    def setUp(self):
        super().setUp()
        self.owner = create_user(_owner=True)
        self.pipeline = Pipeline.create(
            self.faker.unique.name(), pipeline_type=PipelineType.INTEGRATION,
            repo_path=self.repo_path,
        )
        self.block = Block.create(
            f'{self.pipeline.uuid}_shout', 'transformer', self.repo_path, pipeline=self.pipeline,
        )

    async def save(self, records_per_call):
        return await BaseOperation(
            action=OperationType.UPDATE,
            payload=dict(block=dict(configuration=dict(records_per_call=records_per_call))),
            pk=self.block.uuid,
            resource='blocks',
            resource_parent='pipelines',
            resource_parent_id=self.pipeline.uuid,
            user=self.owner,
        ).execute()

    def saved(self):
        pipeline = Pipeline.get(self.pipeline.uuid, repo_path=self.repo_path)
        return pipeline.get_block(self.block.uuid).configuration.get('records_per_call')

    async def test_a_positive_whole_number_is_saved(self):
        response = await self.save(1)
        self.assertNotIn('error', response)
        self.assertEqual(self.saved(), 1)

        await self.save(None)
        self.assertIsNone(self.saved())

    async def test_other_values_are_refused(self):
        for value in (0, -5, 'many'):
            response = await self.save(value)
            self.assertEqual(response['error']['code'], 400, value)
            self.assertIn('positive whole number', response['error']['message'])
        self.assertIsNone(self.saved())


class TriggerRuleTest(AsyncDBTestCase):
    async def save(self, pipeline_type, language, trigger_rule):
        pipeline = Pipeline.create(
            self.faker.unique.name(), pipeline_type=pipeline_type, repo_path=self.repo_path,
        )
        block = Block.create(
            f'{pipeline.uuid}_step', 'transformer', self.repo_path, language=language,
            pipeline=pipeline,
        )
        return await BaseOperation(
            action=OperationType.UPDATE,
            payload=dict(block=dict(configuration=dict(trigger_rule=trigger_rule))),
            pk=block.uuid,
            resource='blocks',
            resource_parent='pipelines',
            resource_parent_id=pipeline.uuid,
            user=create_user(_owner=True),
        ).execute()

    async def test_a_rule_is_saved_where_it_applies(self):
        response = await self.save(PipelineType.PYTHON, 'python', 'all_done')
        self.assertNotIn('error', response)
        self.assertEqual(response['block']['configuration']['trigger_rule'], 'all_done')

    async def test_unknown_rules_and_blocks_it_does_not_apply_to_are_refused(self):
        for pipeline_type, language, rule, message in (
            (PipelineType.PYTHON, 'python', 'one_success', 'not a trigger rule'),
            (PipelineType.PYTHON, 'sql', 'all_done', 'Python blocks'),
            (PipelineType.STREAMING, 'python', 'all_done', 'batch pipelines'),
        ):
            response = await self.save(pipeline_type, language, rule)
            self.assertEqual(response['error']['code'], 400, rule)
            self.assertIn(message, response['error']['message'])


class BlockContentTest(AsyncDBTestCase):
    async def test_an_update_with_content_writes_the_blocks_code(self):
        # The API reference documents content on a block update; the update answered with
        # the block and left its file as it was.
        owner = create_user(_owner=True)
        pipeline = Pipeline.create(self.faker.unique.name(), repo_path=self.repo_path)
        block = Block.create(f'{pipeline.uuid}_load', 'data_loader', self.repo_path,
                             pipeline=pipeline)
        code = "@data_loader\ndef load(*args, **kwargs):\n    return {'n': 1}\n"

        response = await BaseOperation(
            action=OperationType.UPDATE,
            payload=dict(block=dict(content=code)),
            pk=block.uuid,
            resource='blocks',
            resource_parent='pipelines',
            resource_parent_id=pipeline.uuid,
            user=owner,
        ).execute()

        self.assertNotIn('error', response)
        with open(block.file_path) as file:
            self.assertEqual(file.read(), code)
        saved = Pipeline.get(pipeline.uuid, repo_path=self.repo_path).get_block(block.uuid)
        self.assertEqual(saved.content, code)

        refused = await BaseOperation(
            action=OperationType.UPDATE,
            payload=dict(block=dict(content=123)),
            pk=block.uuid,
            resource='blocks',
            resource_parent='pipelines',
            resource_parent_id=pipeline.uuid,
            user=owner,
        ).execute()
        self.assertEqual(refused['error']['code'], 400)
        with open(block.file_path) as file:
            self.assertEqual(file.read(), code)


class BlockUpdateFieldsTest(AsyncDBTestCase):
    """
    The API reference documents executor_config and language on a block update; the update
    answered 200 with the block and kept neither.
    """

    async def update(self, pipeline, block, owner, **fields):
        return await BaseOperation(
            action=OperationType.UPDATE,
            payload=dict(block=fields),
            pk=block.uuid,
            resource='blocks',
            resource_parent='pipelines',
            resource_parent_id=pipeline.uuid,
            user=owner,
        ).execute()

    async def test_an_update_with_executor_config_keeps_it(self):
        owner = create_user(_owner=True)
        pipeline = Pipeline.create(self.faker.unique.name(), repo_path=self.repo_path)
        block = Block.create(f'{pipeline.uuid}_load', 'data_loader', self.repo_path,
                             pipeline=pipeline)
        config = dict(resource_limits=dict(cpu='1', memory='2Gi'))

        response = await self.update(pipeline, block, owner, executor_config=config)

        self.assertNotIn('error', response)
        saved = Pipeline.get(pipeline.uuid, repo_path=self.repo_path).get_block(block.uuid)
        self.assertEqual(saved.executor_config, config)

        refused = await self.update(pipeline, block, owner, executor_config='big')
        self.assertEqual(refused['error']['code'], 400)
        saved = Pipeline.get(pipeline.uuid, repo_path=self.repo_path).get_block(block.uuid)
        self.assertEqual(saved.executor_config, config)

    async def test_an_update_to_another_language_is_refused(self):
        owner = create_user(_owner=True)
        pipeline = Pipeline.create(self.faker.unique.name(), repo_path=self.repo_path)
        block = Block.create(f'{pipeline.uuid}_load', 'data_loader', self.repo_path,
                             pipeline=pipeline)

        same = await self.update(pipeline, block, owner, language='python', color='blue')
        self.assertNotIn('error', same)

        refused = await self.update(pipeline, block, owner, language='sql', color='pink')
        self.assertEqual(refused['error']['code'], 400)
        self.assertIn('language', refused['error']['message'])
        saved = Pipeline.get(pipeline.uuid, repo_path=self.repo_path).get_block(block.uuid)
        self.assertEqual(saved.language, 'python')
        self.assertEqual(saved.color, 'blue')

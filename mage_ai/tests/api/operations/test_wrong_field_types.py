"""
A write whose field has the wrong kind of value is a 400 that names the field, not a 500
with the resource's traceback. Found by the campaign's payload sweep
(tools/payload_fuzz.py, PostgreSQL 16, sign-in on as the owner), one resource at a time.
"""
from mage_ai.api.operations import constants
from mage_ai.orchestration.db.models.schedules import PipelineSchedule
from mage_ai.tests.api.operations.test_base import BaseApiTestCase
from mage_ai.tests.factory import create_pipeline

ODD = [None, 'x', 1, 1.5, True, {'a': 1}, ['x'], [None]]


class WrongFieldTypesTest(BaseApiTestCase):
    async def write(self, action, resource, member, pk=None):
        return await self.build_operation(
            action=action, resource=resource, pk=pk,
            payload={resource[:-1] if resource != 'pipeline_schedules'
                     else 'pipeline_schedule': member},
        ).execute()

    def assert_refused(self, response, field):
        error = response.get('error') or {}
        self.assertEqual(error.get('code'), 400, response)
        self.assertIn(field, error.get('message', ''), response)

    async def test_a_trigger_update(self):
        pipeline = create_pipeline(self.faker.unique.name(), self.repo_path)
        trigger = PipelineSchedule.create(name='t', pipeline_uuid=pipeline.uuid,
                                          schedule_type='api')
        for field, values in (
            ('event_matchers', [v for v in ODD if v is not None and v != ['x']] + [['x']]),
            ('pipeline_uuid', [None, '', 1, {'a': 1}, ['x'], 'no_such_pipeline']),
        ):
            for value in values:
                with self.subTest(field=field, value=value):
                    response = await self.write(constants.UPDATE, 'pipeline_schedules',
                                                {field: value}, pk=trigger.id)
                    self.assert_refused(response, field)
        trigger.refresh()
        self.assertEqual(trigger.pipeline_uuid, pipeline.uuid)
        response = await self.write(constants.UPDATE, 'pipeline_schedules',
                                    dict(event_matchers=[]), pk=trigger.id)
        self.assertIsNone(response.get('error'), response)

    async def test_a_relationship_is_not_set_from_a_payload(self):
        from mage_ai.orchestration.db.models.oauth import Permission, Role

        role = Role.create(name=self.faker.unique.name())
        permission = Permission.create(entity='project', access=1)
        for field in ('role', 'user', 'roles'):
            for value in ('x', 1, {'a': 1}, ['x'], None):
                with self.subTest(field=field, value=value):
                    response = await self.write(constants.UPDATE, 'permissions',
                                                {field: value}, pk=permission.id)
                    self.assert_refused(response, field)
        response = await self.write(constants.UPDATE, 'permissions', dict(access=2),
                                    pk=permission.id)
        self.assertIsNone(response.get('error'), response)
        self.assertIsNotNone(role.id)

    async def test_role_id_lists(self):
        from mage_ai.orchestration.db.models.oauth import Permission, Role
        from mage_ai.tests.factory import create_user

        Role.create_default_roles()
        user = create_user()
        permission = Permission.create(entity='project', access=1)
        odd = ['x', 1, {'a': 1}, ['x'], ['1.5'], [True], [{'a': 1}], [None]]
        for resource, pk, field in (('users', user.id, 'roles_new'),
                                    ('users', user.id, 'role_ids'),
                                    ('permissions', permission.id, 'role_ids')):
            for value in odd:
                with self.subTest(resource=resource, field=field, value=value):
                    response = await self.write(constants.UPDATE, resource, {field: value},
                                                pk=pk)
                    self.assert_refused(response, field)
        response = await self.write(constants.UPDATE, 'users', dict(roles='x'), pk=user.id)
        self.assert_refused(response, 'roles')
        for value in ('x', 1, {'a': 1}, ['x']):
            with self.subTest(create=value):
                response = await self.write(constants.CREATE, 'users', dict(
                    email=f'{self.faker.unique.user_name()}@example.com',
                    password='Campaign-pass-1', password_confirmation='Campaign-pass-1',
                    roles_new=value))
                self.assert_refused(response, 'roles_new')
        viewer = Role.get_role('Viewer')
        response = await self.write(constants.UPDATE, 'users', dict(role_ids=[str(viewer.id)]),
                                    pk=user.id)
        self.assertIsNone(response.get('error'), response)
        # One id as a bare string of digits is that id (mutation testing, L-168).
        from mage_ai.api.utils import id_list

        self.assertEqual(id_list(str(viewer.id), 'role_ids'), [viewer.id])
        self.assertEqual(id_list(' 12 ', 'role_ids'), [12])
        self.assertEqual(id_list(None, 'role_ids'), [])

    async def test_ids_of_user_roles_and_role_permissions(self):
        from mage_ai.orchestration.db.models.oauth import Permission, Role
        from mage_ai.tests.factory import create_user

        role = Role.create(name=self.faker.unique.name())
        user = create_user()
        permission = Permission.create(entity='project', access=1)
        for field in ('role_id', 'user_id'):
            for value in ('x', {'a': 1}, ['x'], [1, 2], True, 1.5):
                with self.subTest(field=field, value=value):
                    member = dict(role_id=role.id, user_id=user.id)
                    member[field] = value
                    response = await self.write(constants.CREATE, 'user_roles', member)
                    self.assert_refused(response, field)
        for field, value in (('permission_ids', 'x'), ('permission_ids', [{'a': 1}]),
                             ('permission_ids', []), ('permission_id', ['x']),
                             ('permission_id', {'a': 1})):
            with self.subTest(field=field, value=value):
                response = await self.write(constants.CREATE, 'role_permissions',
                                            {'role_id': role.id, field: value})
                self.assert_refused(response, field)
        response = await self.write(constants.CREATE, 'role_permissions', dict(
            role_id=role.id, permission_ids=[permission.id]))
        self.assertIsNone(response.get('error'), response)
        response = await self.write(constants.CREATE, 'user_roles', dict(
            role_id=role.id, user_id=user.id))
        self.assertIsNone(response.get('error'), response)

    async def test_a_value_outside_an_enum(self):
        base = dict(uuid=self.faker.unique.user_name(), resource_type='Pipeline',
                    hook_type='operation', operation_type='list')
        for field, value in (('resource_type', 'x'), ('operation_type', 'x'),
                             ('conditions', ['x']), ('stages', ['x'])):
            with self.subTest(field=field):
                response = await self.write(constants.CREATE, 'global_hooks',
                                            dict(base, **{field: value}))
                error = response.get('error') or {}
                self.assertEqual(error.get('code'), 400, response)
                self.assertIn("'x' is not a valid", error.get('message', ''), response)

    async def test_path_fields(self):
        pipeline = create_pipeline(self.faker.unique.name(), self.repo_path)
        cases = [('folders', 'name', dict(path='')), ('folders', 'path', dict(name='f')),
                 ('browser_items', 'path', {}),
                 ('pipelines', 'clone_pipeline_uuid', dict(name=self.faker.unique.name()))]
        for resource, field, rest in cases:
            for value in (1, 1.5, True, {'a': 1}, ['x'], 'a\x00b'):
                with self.subTest(resource=resource, field=field, value=value):
                    response = await self.write(constants.CREATE, resource,
                                                dict(rest, **{field: value}))
                    self.assert_refused(response, field)
        self.assertIsNotNone(pipeline)

    async def test_a_number_field(self):
        pipeline = create_pipeline(self.faker.unique.name(), self.repo_path)
        # int() quotes at most 200 characters of the text (L-140).
        for value in ('x', 'a\x00b', {'a': 1}, ['x'], 'a' * 1000):
            with self.subTest(value=value[:20] if isinstance(value, str) else value):
                response = await self.write(constants.CREATE, 'outputs', dict(
                    block_uuid='block1', pipeline_uuid=pipeline.uuid, sample_count=value))
                self.assert_refused(response, 'sample_count')

    async def test_a_block_create(self):
        pipeline = create_pipeline(self.faker.unique.name(), self.repo_path)

        async def create(member):
            return await self.build_operation(
                action=constants.CREATE, resource='blocks', payload=dict(block=member),
                resource_parent='pipelines', resource_parent_id=pipeline.uuid,
            ).execute()

        for member, field in ((dict(name='x'), 'type'), (dict(uuid='x'), 'type'),
                              (dict(name='x', block_action_object='x'),
                               'block_action_object'),
                              (dict(name='x', block_action_object={'a': 1}),
                               'block_action_object'),
                              (dict(name='x', block_action_object=dict(
                                  object_type='block_file', uuid='nothing')),
                               'block_action_object')):
            with self.subTest(member=member):
                self.assert_refused(await create(member), field)
        response = await create(dict(name='made', type='data_loader', language='python'))
        self.assertIsNone(response.get('error'), response)

    async def test_a_custom_template_object_type(self):
        for value in ('x', 1, True, {'a': 1}, ['x'], '../../x'):
            with self.subTest(value=value):
                response = await self.write(constants.CREATE, 'custom_templates', dict(
                    object_type=value, template_uuid='t'))
                self.assert_refused(response, 'object_type')

    async def test_a_pipeline_update(self):
        pipeline = create_pipeline(self.faker.unique.name(), self.repo_path)
        for field, value in (('add_upstream_for_block_uuid', None),
                             ('add_upstream_for_block_uuid', 1),
                             ('add_upstream_for_block_uuid', {'a': 1}),
                             ('extensions', None), ('extensions', 'x')):
            with self.subTest(field=field, value=value):
                response = await self.write(constants.UPDATE, 'pipelines', {field: value},
                                            pk=pipeline.uuid)
                self.assert_refused(response, field)

    async def test_a_records_id_is_not_changed(self):
        from mage_ai.orchestration.db.models.schedules import PipelineRun

        pipeline = create_pipeline(self.faker.unique.name(), self.repo_path)
        trigger = PipelineSchedule.create(name='t', pipeline_uuid=pipeline.uuid,
                                          schedule_type='api')
        run = PipelineRun.create(pipeline_schedule_id=trigger.id, pipeline_uuid=pipeline.uuid)
        old_id = trigger.id
        for value in (old_id + 1000, -1, 1.5, 'x'):
            with self.subTest(value=value):
                response = await self.write(constants.UPDATE, 'pipeline_schedules',
                                            dict(id=value, name='renamed'), pk=old_id)
                self.assert_refused(response, 'id')
        self.assertIsNotNone(PipelineSchedule.get_by_id(old_id))
        run.refresh()
        self.assertEqual(run.pipeline_schedule_id, old_id)
        # The page sends the trigger back whole, its own id included.
        response = await self.write(constants.UPDATE, 'pipeline_schedules',
                                    dict(id=old_id, name='renamed'), pk=old_id)
        self.assertIsNone(response.get('error'), response)

    async def test_a_tag_needs_a_name(self):
        from mage_ai.orchestration.db.models.tags import Tag

        for member in ({}, dict(name=None), dict(name=''), dict(description='only')):
            with self.subTest(member=member):
                response = await self.write(constants.CREATE, 'tags', member)
                self.assertEqual((response.get('error') or {}).get('code'), 400, response)
        # One saved without a name before this (L-143) does not break the list for everyone.
        Tag.create(description='nameless')
        Tag.create(name='named')
        response = await self.build_operation(action=constants.LIST, resource='tags').execute()
        self.assertIsNone(response.get('error'), response)
        self.assertIn('named', [t.get('name') for t in response['tags']])

    async def test_a_roles_id_lists(self):
        from mage_ai.orchestration.db.models.oauth import Role

        role = Role.create(name=self.faker.unique.name())
        for field in ('permission_ids', 'user_ids'):
            for value in ('x', 1, {'a': 1}, ['x'], [True], [None]):
                with self.subTest(field=field, value=value):
                    response = await self.write(constants.UPDATE, 'roles', {field: value},
                                                pk=role.id)
                    self.assert_refused(response, field)

    async def test_a_trigger_stays_in_a_project_of_the_server(self):
        import os
        import tempfile

        pipeline = create_pipeline(self.faker.unique.name(), self.repo_path)
        trigger = PipelineSchedule.create(name='t', pipeline_uuid=pipeline.uuid,
                                          schedule_type='api', repo_path=self.repo_path)
        outside = tempfile.mkdtemp(prefix='campaign_outside_')
        self.addCleanup(os.rmdir, outside)
        for value in (outside, os.path.relpath(outside, self.repo_path), 'elsewhere'):
            with self.subTest(update=value):
                response = await self.write(constants.UPDATE, 'pipeline_schedules',
                                            dict(repo_path=value), pk=trigger.id)
                self.assert_refused(response, 'repo_path')
            with self.subTest(create=value):
                response = await self.build_operation(
                    action=constants.CREATE, resource='pipeline_schedules',
                    payload=dict(pipeline_schedule=dict(
                        name=self.faker.unique.name(), schedule_type='api', repo_path=value)),
                    resource_parent='pipelines', resource_parent_id=pipeline.uuid,
                ).execute()
                self.assert_refused(response, 'repo_path')
        trigger.refresh()
        self.assertEqual(trigger.repo_path, self.repo_path)
        # The triggers page sends the trigger back with its own folder.
        response = await self.write(constants.UPDATE, 'pipeline_schedules',
                                    dict(repo_path=self.repo_path, name='kept'), pk=trigger.id)
        self.assertIsNone(response.get('error'), response)

    async def test_a_create_under_a_parent_it_is_not_made_under(self):
        from mage_ai.orchestration.db.models.schedules import PipelineRun

        pipeline = create_pipeline(self.faker.unique.name(), self.repo_path)
        trigger = PipelineSchedule.create(name='t', pipeline_uuid=pipeline.uuid,
                                          schedule_type='api')
        run = PipelineRun.create(pipeline_schedule_id=trigger.id, pipeline_uuid=pipeline.uuid)
        for parent, pk in (('pipeline_schedules', trigger.id), ('pipeline_runs', run.id)):
            for resource, member in (('backfills', dict(name='b')),
                                     ('variables', dict(name='v', value=1)),
                                     ('widgets', dict(name='w', type='chart')),
                                     ('blocks', dict(name='b', type='data_loader'))):
                with self.subTest(parent=parent, resource=resource):
                    response = await self.build_operation(
                        action=constants.CREATE, resource=resource,
                        payload={resource[:-1]: member},
                        resource_parent=parent, resource_parent_id=pk,
                    ).execute()
                    error = response.get('error') or {}
                    self.assertEqual(error.get('code'), 400, response)
                    self.assertIn('/api/pipelines/<uuid>/', error.get('message', ''))

    async def test_a_boolean_column(self):
        pipeline = create_pipeline(self.faker.unique.name(), self.repo_path)
        trigger = PipelineSchedule.create(name='t', pipeline_uuid=pipeline.uuid,
                                          schedule_type='api')
        for value in ('x', 1.5, -1, ''):
            with self.subTest(value=value):
                response = await self.build_operation(
                    action=constants.CREATE, resource='pipeline_runs',
                    payload=dict(pipeline_run=dict(passed_sla=value)),
                    resource_parent='pipeline_schedules', resource_parent_id=trigger.id,
                ).execute()
                self.assertEqual((response.get('error') or {}).get('code'), 400, response)

    async def test_a_change_that_makes_the_pipeline_invalid(self):
        from mage_ai.data_preparation.models.block import Block

        pipeline = create_pipeline(self.faker.unique.name(), self.repo_path)
        Block.create('taken', 'data_loader', self.repo_path, pipeline=pipeline)
        response = await self.build_operation(
            action=constants.CREATE, resource='widgets',
            payload=dict(widget=dict(uuid='taken', type='chart')),
            resource_parent='pipelines', resource_parent_id=pipeline.uuid,
        ).execute()
        error = response.get('error') or {}
        self.assertEqual(error.get('code'), 400, response)
        self.assertIn('already exists', error.get('message', ''))

    async def test_a_block_update_with_null_lists(self):
        from mage_ai.data_preparation.models.block import Block

        pipeline = create_pipeline(self.faker.unique.name(), self.repo_path)
        block = Block.create('loader', 'data_loader', self.repo_path, pipeline=pipeline)
        for field in ('callback_blocks', 'conditional_blocks'):
            with self.subTest(field=field):
                response = await self.build_operation(
                    action=constants.UPDATE, resource='blocks', pk=block.uuid,
                    payload=dict(block={field: None}),
                    resource_parent='pipelines', resource_parent_id=pipeline.uuid,
                ).execute()
                self.assert_refused(response, field)

    async def test_saving_a_trigger_to_the_pipelines_triggers_file(self):
        from pathlib import Path

        pipeline = create_pipeline(self.faker.unique.name(), self.repo_path)
        other = create_pipeline(self.faker.unique.name(), self.repo_path)
        others = PipelineSchedule.create(name='theirs', pipeline_uuid=other.uuid,
                                         schedule_type='api')

        async def save(value):
            return await self.build_operation(
                action=constants.CREATE, resource='pipeline_triggers',
                payload=dict(pipeline_trigger=dict(pipeline_schedule_id=value)),
                resource_parent='pipelines', resource_parent_id=pipeline.uuid,
            ).execute()

        for value in ({'a': 1}, ['x'], 1.5):
            with self.subTest(value=value):
                self.assert_refused(await save(value), 'pipeline_schedule_id')
        for value in (-1, 10 ** 9, others.id):
            with self.subTest(value=value):
                response = await save(value)
                self.assertEqual((response.get('error') or {}).get('code'), 404, response)
        # Another pipeline's trigger is not written into this pipeline's file.
        self.assertFalse(Path(pipeline.dir_path, 'triggers.yaml').exists())

    async def test_a_block_renamed_to_a_widgets_uuid(self):
        from mage_ai.data_preparation.models.block import Block
        from mage_ai.data_preparation.models.pipeline import Pipeline

        pipeline = create_pipeline(self.faker.unique.name(), self.repo_path)
        block = Block.create('loader', 'data_loader', self.repo_path, pipeline=pipeline)
        response = await self.build_operation(
            action=constants.CREATE, resource='widgets',
            payload=dict(widget=dict(uuid='chart_one', type='chart')),
            resource_parent='pipelines', resource_parent_id=pipeline.uuid,
        ).execute()
        self.assertIsNone(response.get('error'), response)
        response = await self.build_operation(
            action=constants.UPDATE, resource='blocks', pk=block.uuid,
            payload=dict(block=dict(name='chart_one')),
            resource_parent='pipelines', resource_parent_id=pipeline.uuid,
        ).execute()
        # As a rename to another block's name is: already exists.
        self.assertEqual((response.get('error') or {}).get('code'), 409, response)
        # The pipeline still loads, the block under its old name (L-152).
        loaded = Pipeline.get(pipeline.uuid, repo_path=self.repo_path)
        self.assertIn('loader', loaded.blocks_by_uuid)
        self.assertIn('chart_one', loaded.widgets_by_uuid)

    async def test_a_block_renamed_to_a_path(self):
        from mage_ai.data_preparation.models.block import Block
        from mage_ai.data_preparation.models.pipeline import Pipeline

        pipeline = create_pipeline(self.faker.unique.name(), self.repo_path)
        block = Block.create('loader', 'data_loader', self.repo_path, pipeline=pipeline)
        for name in ('../../escaped', '../escaped', '/tmp/escaped'):
            with self.subTest(name=name):
                response = await self.build_operation(
                    action=constants.UPDATE, resource='blocks', pk=block.uuid,
                    payload=dict(block=dict(name=name)),
                    resource_parent='pipelines', resource_parent_id=pipeline.uuid,
                ).execute()
                self.assertIn((response.get('error') or {}).get('code'), (400, 409), response)
                loaded = Pipeline.get(pipeline.uuid, repo_path=self.repo_path)
                self.assertEqual(list(loaded.blocks_by_uuid), ['loader'])
        # The next save of the pipeline writes the block under its own name (L-153).
        response = await self.write(constants.UPDATE, 'pipelines',
                                    dict(description='saved again'), pk=pipeline.uuid)
        self.assertIsNone(response.get('error'), response)
        loaded = Pipeline.get(pipeline.uuid, repo_path=self.repo_path)
        self.assertEqual([b.uuid for b in loaded.blocks_by_uuid.values()], ['loader'])

    async def test_a_widget_update_keeps_the_pipeline_whole(self):
        from mage_ai.data_preparation.models.block import Block
        from mage_ai.data_preparation.models.pipeline import Pipeline

        pipeline = create_pipeline(self.faker.unique.name(), self.repo_path)
        Block.create('loader', 'data_loader', self.repo_path, pipeline=pipeline)
        response = await self.build_operation(
            action=constants.CREATE, resource='widgets',
            payload=dict(widget=dict(uuid='chart_one', type='chart')),
            resource_parent='pipelines', resource_parent_id=pipeline.uuid,
        ).execute()
        self.assertIsNone(response.get('error'), response)
        # As the chart's page edits it: its settings, its color, how it runs (L-154).
        for member in (dict(configuration=dict(chart_type='bar chart')), dict(color='blue'),
                       dict(executor_type='local_python'), dict(timeout=30),
                       dict(retry_config=dict(retries=1))):
            with self.subTest(member=member):
                response = await self.build_operation(
                    action=constants.UPDATE, resource='widgets', pk='chart_one',
                    payload=dict(widget=member),
                    resource_parent='pipelines', resource_parent_id=pipeline.uuid,
                ).execute()
                self.assertIsNone(response.get('error'), response)
                loaded = Pipeline.get(pipeline.uuid, repo_path=self.repo_path)
                self.assertEqual(list(loaded.blocks_by_uuid), ['loader'])
                self.assertEqual(list(loaded.widgets_by_uuid), ['chart_one'])
        # As the chart's rename sends it: the widget as read, with its new name.
        shown = next(w for w in (await self.build_operation(
            action=constants.DETAIL, resource='pipelines', pk=pipeline.uuid,
        ).execute())['pipeline']['widgets'] if w['uuid'] == 'chart_one')
        response = await self.build_operation(
            action=constants.UPDATE, resource='widgets', pk='chart_one',
            payload=dict(widget=dict(shown, name='chart_two', executor_type=None)),
            resource_parent='pipelines', resource_parent_id=pipeline.uuid,
        ).execute()
        self.assertIsNone(response.get('error'), response)
        loaded = Pipeline.get(pipeline.uuid, repo_path=self.repo_path)
        self.assertEqual(list(loaded.blocks_by_uuid), ['loader'])
        self.assertEqual(list(loaded.widgets_by_uuid), ['chart_two'])

    async def test_a_widget_update_with_fields_of_the_wrong_kind(self):
        pipeline = create_pipeline(self.faker.unique.name(), self.repo_path)
        response = await self.build_operation(
            action=constants.CREATE, resource='widgets',
            payload=dict(widget=dict(uuid='chart_one', type='chart')),
            resource_parent='pipelines', resource_parent_id=pipeline.uuid,
        ).execute()
        self.assertIsNone(response.get('error'), response)
        for field, value in (('configuration', None), ('configuration', 'x'), ('name', None),
                             ('downstream_blocks', ['x', 1, None]),
                             ('upstream_blocks', 'x')):
            with self.subTest(field=field, value=value):
                response = await self.build_operation(
                    action=constants.UPDATE, resource='widgets', pk='chart_one',
                    payload=dict(widget={field: value}),
                    resource_parent='pipelines', resource_parent_id=pipeline.uuid,
                ).execute()
                self.assert_refused(response, field)

    async def test_a_pipeline_save_with_a_block_uuid_that_is_not_text(self):
        from mage_ai.data_preparation.models.block import Block

        pipeline = create_pipeline(self.faker.unique.name(), self.repo_path)
        Block.create('loader', 'data_loader', self.repo_path, pipeline=pipeline)
        shown = (await self.build_operation(
            action=constants.DETAIL, resource='pipelines', pk=pipeline.uuid,
        ).execute())['pipeline']
        for value in (None, 1, 1.5, True, {'a': 1}, ['x'], ''):
            with self.subTest(value=value):
                body = dict(shown, blocks=[dict(shown['blocks'][0], uuid=value)])
                response = await self.write(constants.UPDATE, 'pipelines', body,
                                            pk=pipeline.uuid)
                self.assert_refused(response, 'uuid')

    async def test_an_unknown_format_of_users(self):
        from mage_ai.orchestration.db.models.oauth import Role
        from mage_ai.tests.factory import create_user

        Role.create_default_roles()
        create_user(roles_new=[Role.get_role('Viewer')])
        for value in ('abc', '', '-1'):
            with self.subTest(value=value):
                response = await self.build_operation(
                    action=constants.LIST, resource='users', meta={'_format': value},
                ).execute()
                self.assertIsNone(response.get('error'), response)
                self.assertTrue(response['users'])

    async def test_a_list_under_a_parent_it_is_not_listed_under(self):
        from unittest.mock import patch

        from mage_ai.orchestration.db.models.schedules import PipelineRun

        pipeline = create_pipeline(self.faker.unique.name(), self.repo_path)
        trigger = PipelineSchedule.create(name='t', pipeline_uuid=pipeline.uuid,
                                          schedule_type='api')
        run = PipelineRun.create(pipeline_schedule_id=trigger.id, pipeline_uuid=pipeline.uuid)
        # With sign-in on the policy reads the parent first, as a pipeline (L-160).
        with patch('mage_ai.api.utils.REQUIRE_USER_AUTHENTICATION', True), \
                patch('mage_ai.api.policies.BasePolicy.REQUIRE_USER_AUTHENTICATION', True):
            for parent, pk, resource in (
                ('pipeline_schedules', trigger.id, 'blocks'),
                ('pipeline_schedules', trigger.id, 'backfills'),
                ('pipeline_runs', run.id, 'backfills'),
                ('pipeline_schedules', trigger.id, 'variables'),
                ('pipeline_runs', run.id, 'variables'),
                ('pipeline_schedules', trigger.id, 'widgets'),
                ('pipeline_runs', run.id, 'widgets'),
            ):
                with self.subTest(parent=parent, resource=resource):
                    response = await self.build_operation(
                        action=constants.LIST, resource=resource,
                        resource_parent=parent, resource_parent_id=pk,
                    ).execute()
                    self.assertEqual((response.get('error') or {}).get('code'), 404,
                                     response)

    async def test_query_values_a_list_cannot_read(self):
        # Query values a list parsed and failed on, each a 500 (L-161).
        for resource, query in (
            ('execution_frameworks', dict(level=['abc'])),
            ('pipelines', dict(from_history_days=['1e400'])),
            ('pipelines', dict(from_history_days=['99999999999999999999999'])),
            ('roles', dict(entity=['abc'])),
            ('global_hooks', {'resource_type[]': ['abc']}),
            ('files', dict(pattern=['['])),
            ('files', dict(exclude_pattern=['['])),
            ('browser_items', dict(include_pattern=['['])),
        ):
            with self.subTest(resource=resource, query=query):
                response = await self.build_operation(
                    action=constants.LIST, resource=resource, query=query,
                ).execute()
                self.assertEqual((response.get('error') or {}).get('code'), 400, response)

    async def test_a_pipelines_blocks_in_another_format(self):
        from mage_ai.data_preparation.models.block import Block

        pipeline = create_pipeline(self.faker.unique.name(), self.repo_path)
        Block.create('loader', 'data_loader', self.repo_path, pipeline=pipeline)
        for value in ('abc', '-1'):
            with self.subTest(value=value):
                response = await self.build_operation(
                    action=constants.LIST, resource='blocks', meta={'_format': value},
                    resource_parent='pipelines', resource_parent_id=pipeline.uuid,
                ).execute()
                self.assertIsNone(response.get('error'), response)
                self.assertEqual([b['uuid'] for b in response['blocks']], ['loader'])

    def test_the_block_presenters_attributes_are_its_fields(self):
        # 'configuration' 'documentation' without a comma were one attribute,
        # 'configurationdocumentation', in the presenter and the policy matrix (L-164).
        from mage_ai.api.presenters.BlockPresenter import BlockPresenter

        self.assertIn('configuration', BlockPresenter.default_attributes)
        self.assertIn('documentation', BlockPresenter.default_attributes)
        self.assertNotIn('configurationdocumentation', BlockPresenter.default_attributes)

    async def test_a_log_path_outside_the_pipelines_logs(self):
        pipeline = create_pipeline(self.faker.unique.name(), self.repo_path)
        for value in ('abc', '../../etc/passwd', '/etc/passwd'):
            with self.subTest(value=value):
                response = await self.build_operation(
                    action=constants.LIST, resource='logs', query=dict(log_path=[value]),
                    resource_parent='pipelines', resource_parent_id=pipeline.uuid,
                ).execute()
                error = response.get('error') or {}
                self.assertEqual(error.get('code'), 400, response)
                self.assertIn('is not in the project directory', error.get('message', ''))

    async def test_integration_sources_of_a_block_the_pipeline_lacks(self):
        pipeline = create_pipeline(self.faker.unique.name(), self.repo_path)
        response = await self.build_operation(
            action=constants.LIST, resource='integration_sources',
            query={'block_uuid[]': ['nope']},
            resource_parent='pipelines', resource_parent_id=pipeline.uuid,
        ).execute()
        error = response.get('error') or {}
        self.assertEqual(error.get('code'), 404, response)
        self.assertIn('nope', error.get('message', ''))

    async def test_a_trigger_name_is_one_per_pipeline(self):
        from mage_ai.data_preparation.models.triggers import Trigger

        pipeline = create_pipeline(self.faker.unique.name(), self.repo_path)
        other = create_pipeline(self.faker.unique.name(), self.repo_path)

        async def create(parent, name):
            return await self.build_operation(
                action=constants.CREATE, resource='pipeline_schedules',
                payload=dict(pipeline_schedule=dict(name=name, schedule_type='api')),
                resource_parent='pipelines', resource_parent_id=parent.uuid,
            ).execute()

        self.assertIsNone((await create(pipeline, 'daily')).get('error'))
        # Another pipeline's trigger may have the name.
        self.assertIsNone((await create(other, 'daily')).get('error'))
        again = await create(pipeline, 'daily')
        self.assertEqual((again.get('error') or {}).get('code'), 400, again)
        self.assertIn('daily', again['error']['message'])
        second = await create(pipeline, 'hourly')
        renamed = await self.write(constants.UPDATE, 'pipeline_schedules', dict(name='daily'),
                                   pk=second['pipeline_schedule']['id'])
        self.assertEqual((renamed.get('error') or {}).get('code'), 400, renamed)
        self.assertEqual(PipelineSchedule.query.filter(
            PipelineSchedule.pipeline_uuid == pipeline.uuid,
            PipelineSchedule.name == 'daily').count(), 1)
        # So the triggers in code find the one they name (L-169).
        PipelineSchedule.create_or_update(Trigger(
            name='daily', pipeline_uuid=pipeline.uuid, schedule_type='api', sla=120,
        ))
        self.assertEqual(PipelineSchedule.query.filter(
            PipelineSchedule.pipeline_uuid == pipeline.uuid,
            PipelineSchedule.name == 'daily').one().sla, 120)

"""
Write requests with bodies the API should refuse: answered 400, 404 or 405, not 500. A probe
of every resource's create and update with odd bodies found 330 answers of 500 (I-891).
"""
import errno
import os
from types import SimpleNamespace
from unittest.mock import MagicMock

from git.exc import GitCommandError
from sqlalchemy.exc import IntegrityError

from mage_ai.api import views
from mage_ai.api.operations import constants
from mage_ai.tests.api.operations.test_base import BaseApiTestCase


class OddBodiesTest(BaseApiTestCase):
    async def answer(self, **kwargs):
        response = await self.build_operation(**kwargs).execute()
        return (response.get('error') or {}).get('code'), response

    def refused(self, error: Exception, action=constants.CREATE, payload=None):
        operation = self.build_operation(
            action=action,
            payload=payload or {'block': {'name': 'x'}},
            resource='blocks',
        )
        return operation._BaseOperation__request_error(error)

    async def test_a_body_or_member_that_is_not_an_object_is_a_400(self):
        cases = [
            ('blocks', {'block': 'x'}, 'block is a JSON object, not text.'),
            ('blocks', {'block': []}, 'block is a JSON object, not a list.'),
            ('pipelines', {'pipeline': 7}, 'pipeline is a JSON object, not a number.'),
            ('pipelines', [1, 2], 'The request body is a JSON object, not a list of numbers.'),
        ]
        for action in (constants.CREATE, constants.UPDATE):
            for resource, payload, message in cases:
                with self.subTest(action=action, resource=resource, payload=payload):
                    code, response = await self.answer(
                        action=action, resource=resource, payload=payload, pk='p')
                    self.assertEqual(code, 400, response)
                    self.assertEqual(response['error']['message'], message)

    async def test_a_create_without_what_it_needs_is_a_400(self):
        cases = [
            ('blocks', {}, 'name or uuid or block_action_object is required.'),
            ('blocks', {'block': None}, 'name or uuid or block_action_object is required.'),
            ('blocks', {'block': {'name': ''}}, 'name or uuid or block_action_object'),
            ('pipelines', {'pipeline': {}}, 'name or clone_pipeline_uuid is required.'),
            ('custom_templates', {}, 'object_type is required.'),
            ('projects', {'project': {'type': 'standalone'}}, 'uuid is required.'),
            ('pipeline_schedules', {}, 'belong to a pipeline: /api/pipelines/<uuid>/pipeline_'),
            ('pipeline_runs', {}, '/api/pipeline_schedules/<uuid>/pipeline_runs.'),
            ('downloads', {}, 'pipeline or file: /api/pipelines/<uuid>/downloads or /api/fi'),
        ]
        for resource, payload, message in cases:
            with self.subTest(resource=resource, payload=payload):
                code, response = await self.answer(
                    action=constants.CREATE, resource=resource, payload=payload)
                self.assertEqual(code, 400, response)
                self.assertIn(message, response['error']['message'])

    async def test_a_field_of_another_shape_than_declared_is_a_400(self):
        cases = [
            ('pipelines', {'pipeline': {'blocks': 'x'}}, 'blocks is a list of objects, not text.'),
            ('pipelines', {'pipeline': {'blocks': [1]}},
             'blocks is a list of objects, not a list of numbers.'),
            ('pipelines', {'pipeline': {'settings': 'x'}}, 'settings is an object, not text.'),
            ('blocks', {'block': {'configuration': 'x'}}, 'configuration is an object, not text.'),
            ('blocks', {'block': {'upstream_blocks': [{}]}},
             'upstream_blocks is a list of text, not a list of objects.'),
            ('pipeline_runs', {'pipeline_run': {'variables': 'x'}},
             'variables is an object, not text.'),
            ('pipeline_runs', {'pipeline_run': {'variables': ['a']}},
             'variables is an object, not a list of text.'),
        ]
        for resource, payload, message in cases:
            with self.subTest(resource=resource, payload=payload):
                code, response = await self.answer(
                    action=constants.UPDATE, resource=resource, payload=payload, pk='p')
                self.assertEqual(code, 400, response)
                self.assertEqual(response['error']['message'], message)

    async def test_a_value_outside_the_declared_choices_is_a_400(self):
        # A pipeline of type "nonsense" was stored and then answered 500 on every read.
        for action in (constants.CREATE, constants.UPDATE):
            with self.subTest(action=action):
                code, response = await self.answer(
                    action=action, resource='pipelines', pk='p',
                    payload={'pipeline': {'name': 'orders', 'type': 'nonsense'}})
                self.assertEqual(code, 400, response)
                self.assertEqual(
                    response['error']['message'],
                    'type is one of integration, databricks, python, pyspark, streaming, '
                    "execution_framework, not 'nonsense'.",
                )
        # A block of an unknown type answered 500 ("'NoneType' object is not callable"), one
        # of an unknown language "cobol is required."; a trigger listed its enum's names.
        for resource, payload, message in (
            ('blocks', {'block': {'type': 'nonsense'}}, "type is one of callback, "),
            ('blocks', {'block': {'language': 'cobol'}},
             "language is one of markdown, python, r, rust, sql, yaml, not 'cobol'."),
            ('pipeline_schedules', {'pipeline_schedule': {'schedule_type': 'TIME'}},
             "schedule_type is one of api, event, time, after_run, not 'TIME'."),
            ('pipeline_schedules', {'pipeline_schedule': {'status': 'weird'}},
             "status is one of active, inactive, not 'weird'."),
        ):
            with self.subTest(resource=resource, payload=payload):
                code, response = await self.answer(
                    action=constants.UPDATE, resource=resource, payload=payload, pk='p')
                self.assertEqual(code, 400, response)
                self.assertIn(message, response['error']['message'])

    async def test_a_blank_name_is_a_400(self):
        for resource, payload, message in (
            ('pipelines', {'pipeline': {'name': ''}}, 'name cannot be blank.'),
            ('pipelines', {'pipeline': {'name': None}}, 'name cannot be null.'),
            ('pipelines', {'pipeline': {'tags': None}}, 'tags cannot be null.'),
            ('pipelines', {'pipeline': {'type': None}}, 'type cannot be null.'),
            ('blocks', {'block': {'name': '  '}}, 'name cannot be blank.'),
            ('blocks', {'block': {'configuration': None}}, 'configuration cannot be null.'),
            ('blocks', {'block': {'upstream_blocks': None}}, 'upstream_blocks cannot be null.'),
        ):
            with self.subTest(resource=resource, payload=payload):
                code, response = await self.answer(
                    action=constants.UPDATE, resource=resource, payload=payload, pk='p')
                self.assertEqual(code, 400, response)
                self.assertEqual(response['error']['message'], message)

    async def test_a_name_already_taken_is_a_409(self):
        for _ in range(2):
            code, response = await self.answer(
                action=constants.CREATE,
                resource='pipelines',
                payload={'pipeline': {'name': 'taken_name'}},
            )
        self.assertEqual(code, 409, response)
        self.assertEqual(response['error']['type'], 'already_exists')
        self.assertIn('Pipeline taken_name already exists.', response['error']['message'])
        self.assertEqual(response['error']['exception'], response['error']['message'])

    async def test_a_block_name_taken_keeps_the_ui_marker(self):
        """edit.tsx offers the existing block's file when the exception starts with it."""
        block = dict(name='taken_block', type='data_loader', language='python',
                     require_unique_name=True)
        for _ in range(2):
            code, response = await self.answer(
                action=constants.CREATE, resource='blocks', payload={'block': dict(block)})
        self.assertEqual(code, 409, response)
        self.assertTrue(response['error']['exception'].startswith('[ERR_BLOCK_EXISTS]'))

    async def test_a_trigger_with_odd_values_is_a_400(self):
        pipeline = self.pipeline if hasattr(self, 'pipeline') else None
        uuid = pipeline.uuid if pipeline else 'odd_values'
        if not pipeline:
            await self.answer(action=constants.CREATE, resource='pipelines',
                              payload={'pipeline': {'name': uuid}})
        cases = [
            ({'schedule_interval': 'x'}, 'Cron expression is invalid'),
            ({'schedule_interval': []}, 'schedule_interval is text, not a list.'),
            ({'schedule_type': 'x'},
             "schedule_type is one of api, event, time, after_run, not 'x'."),
            ({'status': 'paused'}, "status is one of active, inactive, not 'paused'."),
            ({'start_time': 'x'}, "start_time is not a date: 'x'"),
            ({'start_time': '2026-13-45'}, 'start_time is not a date'),
            ({'start_time': 7}, 'start_time is a date as text, not a number.'),
            ({'tags': 'x'}, 'tags is a list of text, not text.'),
            ({'variables': 'x'}, 'variables is an object, not text.'),
            ({'sla': []}, 'sla has the wrong type (a list)'),
        ]
        for fields, message in cases:
            with self.subTest(fields=fields):
                code, response = await self.answer(
                    action=constants.CREATE,
                    resource='pipeline_schedules',
                    resource_parent='pipelines',
                    resource_parent_id=uuid,
                    payload={'pipeline_schedule': dict(name='t', **fields)},
                )
                self.assertEqual(code, 400, response)
                self.assertIn(message, response['error']['message'])

    async def test_widgets_and_variables_of_a_pipeline_without_what_they_need_are_a_400(self):
        await self.answer(action=constants.CREATE, resource='pipelines',
                          payload={'pipeline': {'name': 'with_children'}})
        under = dict(resource_parent='pipelines', resource_parent_id='with_children')
        cases = [
            (constants.CREATE, 'widgets', {}, 'name or uuid is required.'),
            (constants.CREATE, 'widgets', {'widget': {'name': []}}, 'name or uuid is required.'),
            (constants.CREATE, 'widgets', {'widget': {'name': 'w', 'type': 'x'}},
             "A widget is a chart, not 'x'."),
            (constants.CREATE, 'variables', {}, 'Invalid variable name syntax'),
            (constants.CREATE, 'variables', {'variable': {'name': None, 'value': 1}},
             'Invalid variable name syntax'),
        ]
        for action, resource, payload, message in cases:
            with self.subTest(resource=resource, payload=payload):
                code, response = await self.answer(
                    action=action, resource=resource, payload=payload, **under)
                self.assertEqual(code, 400, response)
                self.assertIn(message, response['error']['message'])
        # An update without a name keeps the variable the path names.
        await self.answer(action=constants.CREATE, resource='variables',
                          payload={'variable': {'name': 'rate', 'value': 1}}, **under)
        code, response = await self.answer(action=constants.UPDATE, resource='variables',
                                           pk='rate', payload={'variable': {'value': 2}},
                                           **under)
        self.assertIsNone(code, response)

    async def test_a_resource_without_a_create_is_a_405(self):
        code, response = await self.answer(
            action=constants.CREATE, resource='client_pages', payload={})
        self.assertEqual(code, 405, response)

    async def test_a_field_the_model_does_not_have_is_a_400(self):
        code, response = await self.answer(
            action=constants.CREATE,
            resource='permissions',
            payload={'permission': {'name': 'x'}},
        )
        self.assertEqual(code, 400, response)
        self.assertIn("'name' is an invalid keyword argument", response['error']['message'])

    async def test_a_field_of_the_wrong_type_is_a_400(self):
        code, response = await self.answer(
            action=constants.CREATE,
            resource='pipelines',
            payload={'pipeline': {'name': 123}},
        )
        self.assertEqual(code, 400, response)
        self.assertEqual(response['error']['message'], 'name is text, not a number.')

    def test_errors_from_what_the_request_asked_for(self):
        path = os.path.join('a', 'b')
        long_name = OSError(errno.ENAMETOOLONG, 'File name too long', 'x' * 300)
        unique = IntegrityError('INSERT', {}, Exception('UNIQUE constraint failed: role.name'))
        cases = [
            (KeyError('dir_path'), 400, 'dir_path is required.'),
            (TypeError("f() missing 1 required positional argument: 'name'"), 400, 'f()'),
            (TypeError("f() got an unexpected keyword argument 'x'"), 400, "argument 'x'"),
            (FileNotFoundError(errno.ENOENT, 'No such file or directory', path), 404, path),
            (FileExistsError(errno.EEXIST, 'File exists', path), 400, f'File exists: {path}'),
            (IsADirectoryError(errno.EISDIR, 'Is a directory', path), 400, path),
            (long_name, 400, 'File name too long'),
            (unique, 400, 'A record with these values already exists.'),
            (GitCommandError(['git', 'checkout', 'x'], 1, stderr='no branch x'), 400,
             'no branch x'),
        ]
        for error, code, message in cases:
            with self.subTest(error=repr(error)):
                refused = self.refused(error)
                self.assertIsNotNone(refused)
                self.assertEqual(refused.code, code)
                self.assertIn(message, refused.message)

    def test_server_faults_stay_500(self):
        """Errors not caused by the request keep their trace and their 500."""
        cases = [
            KeyError('name'),  # a key the request has: the server's own lookup failed
            KeyError(3),
            AttributeError("'str' object has no attribute 'keys'"),
            AttributeError("'NoneType' object has no attribute 'uuid'"),
            TypeError("unsupported operand type(s) for +: 'int' and 'str'"),
            ConnectionResetError(errno.ECONNRESET, 'Connection reset by peer'),
            PermissionError(errno.EACCES, 'Permission denied', '/etc/x'),
            ValueError('bad'),
        ]
        for error in cases:
            with self.subTest(error=repr(error)):
                self.assertIsNone(self.refused(error))
        self.assertIsNone(self.refused(KeyError('dir_path'), action=constants.LIST))

    async def test_a_body_that_is_not_json_is_a_400(self):
        for body in (b'{not json', b'\xff\xfe', b'[1,'):
            with self.subTest(body=body):
                handler = MagicMock()
                handler.request = SimpleNamespace(
                    body=body,
                    body_arguments={},
                    current_user=None,
                    error=None,
                    files={},
                    headers={},
                    method='POST',
                    oauth_token=None,
                    query_arguments={'_http_error_codes': [b'true']},
                )
                await views.execute_operation(handler, 'pipelines')
                handler.set_status.assert_called_with(400)
                written = handler.write.call_args[0][0]
                self.assertIn('not valid JSON', written['error']['message'])

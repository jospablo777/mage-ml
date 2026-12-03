"""
Typed run variables (orchestration/run_variables.py): declarations, the values each type
takes and refuses, and every place a run gets its variables: run creation through the API
and trigger_pipeline (refused with every problem), trigger saves, global variable saves,
`mage run`, a scheduled run's start (failed before any block runs), and the OpenAPI
description of API triggers.
"""
import asyncio
import textwrap
from pathlib import Path
from unittest.mock import patch

from mage_ai.api.errors import ApiError
from mage_ai.data_preparation.models.block import Block
from mage_ai.data_preparation.models.pipeline import Pipeline
from mage_ai.data_preparation.models.triggers import ScheduleType
from mage_ai.orchestration import run_variables
from mage_ai.orchestration.db.models.schedules import PipelineRun, PipelineSchedule
from mage_ai.orchestration.run_variables import RunVariableError, check, coerce, parse
from mage_ai.tests.base_test import DBTestCase, TestCase

TYPES = {
    'shift': {'type': 'number', 'min': 0, 'max': 5},
    'region': {'type': 'choice', 'values': ['eu', 'us'], 'required': True},
    'day': 'date',
    'limit': {'type': 'integer', 'description': 'Rows at most.'},
    'dry_run': 'boolean',
}

SAVE = '''
from pathlib import Path


@data_loader
def save(*args, **kwargs):
    Path(kwargs['marker']).write_text(repr((kwargs['shift'], kwargs['region'], kwargs['day'])))
'''


def spec(kind, **options):
    return parse({'v': {'type': kind, **options}})['v']


class DeclarationTest(TestCase):
    def test_a_declaration_is_read_with_its_shorthand(self):
        types = parse(TYPES)
        self.assertEqual(types['day'].type, 'date')
        self.assertTrue(types['region'].required)
        self.assertEqual(types['limit'].description, 'Rows at most.')
        self.assertEqual(types['shift'].options, {'min': 0, 'max': 5})

    def test_every_wrong_declaration_is_named(self):
        with self.assertRaises(RunVariableError) as caught:
            parse({
                'a': 'decimal',
                'b': {'type': 'integer', 'values': [1]},
                'c': {'type': 'choice'},
                'd': {'type': 'string', 'pattern': '['},
                'e': {'type': 'list', 'items': 'json'},
                'f': {'type': 'number', 'min': 'zero'},
            })
        problems = caught.exception.problems
        self.assertEqual(len(problems), 6)
        self.assertIn("Variable a has type 'decimal'", problems[0])
        self.assertIn('does not take values', problems[1])
        self.assertIn('needs values', problems[2])
        self.assertIn('not a regular expression', problems[3])
        self.assertIn('items of variable e', problems[4])
        self.assertIn('min of variable f is a number', problems[5])

    def test_a_stand_in_object_declares_nothing(self):
        class Anything:
            variable_types = object()

        self.assertEqual(run_variables.types_of(Anything()), {})


class CoerceTest(TestCase):
    def test_text_becomes_its_type(self):
        self.assertEqual(coerce(spec('integer'), '42'), 42)
        self.assertEqual(coerce(spec('integer'), 3.0), 3)
        self.assertEqual(coerce(spec('number'), '2.5'), 2.5)
        self.assertEqual(coerce(spec('number'), '2'), 2)
        self.assertIs(coerce(spec('boolean'), 'Yes'), True)
        self.assertIs(coerce(spec('boolean'), 'false'), False)
        self.assertEqual(coerce(spec('date'), ' 2026-12-01 '), '2026-12-01')
        self.assertEqual(coerce(spec('datetime'), '2026-12-01T10:00:00Z'),
                         '2026-12-01T10:00:00+00:00')
        self.assertEqual(coerce(spec('choice', values=[1, 2]), '2'), 2)
        self.assertEqual(coerce(spec('list', items='integer'), '1, 2,3'), [1, 2, 3])
        self.assertEqual(coerce(spec('list', items='integer'), '[1, 2]'), [1, 2])
        self.assertEqual(coerce(spec('json'), '{"a": 1}'), {'a': 1})
        self.assertEqual(coerce(spec('string'), 7), '7')

    def test_wrong_values_say_why(self):
        for kind, options, value, reason in (
            ('integer', {}, '2.5', 'is not an integer'),
            ('integer', {}, True, 'is not an integer'),
            ('number', {}, 'nan', 'is not a number'),
            ('number', {'min': 0}, -1, 'is less than 0'),
            ('number', {'max': 5}, '6', 'is more than 5'),
            ('boolean', {}, 'maybe', 'is not true or false'),
            ('date', {}, '12/01/2026', 'is not a date (YYYY-MM-DD)'),
            ('datetime', {}, 'tomorrow', 'is not an ISO 8601 date-time'),
            ('choice', {'values': ['eu', 'us']}, 'asia', 'is not one of eu, us'),
            ('string', {'pattern': '[a-z]+'}, 'A1', r'does not match [a-z]+'),
            ('string', {'max_length': 2}, 'abc', 'is longer than 2 characters'),
            ('list', {'items': 'integer'}, '1,x', 'item 1 is not an integer'),
            ('json', {}, '{', 'is not JSON'),
            ('json', {}, '3', 'is not a JSON object or list'),
            ('integer', {}, [1], 'is not an integer'),
        ):
            with self.subTest(kind=kind, value=value):
                with self.assertRaises(ValueError) as caught:
                    coerce(spec(kind, **options), value)
                self.assertEqual(str(caught.exception), reason)

    def test_check_names_every_problem_and_skips_what_is_unset(self):
        types = parse(TYPES)
        with self.assertRaises(RunVariableError) as caught:
            check(types, {'shift': '9', 'day': 'soon', 'limit': '', 'other': 'x'})
        self.assertEqual(caught.exception.problems, [
            "Variable shift (number): '9' is more than 5.",
            'Variable region is required.',
            "Variable day (date): 'soon' is not a date (YYYY-MM-DD).",
        ])
        self.assertEqual(check(types, {'region': 'eu', 'limit': '10'}),
                         {'region': 'eu', 'limit': 10})
        self.assertEqual(check(types, {}, require=False), {})


class RunVariablesTest(DBTestCase):
    def setUp(self):
        super().setUp()
        self.pipeline = Pipeline.create(self.faker.unique.name(), repo_path=self.repo_path)
        self.pipeline.variables = {'shift': 1}
        self.pipeline.variable_types = TYPES
        self.pipeline.save()
        block = Block.create(f'{self.pipeline.uuid}_save', 'data_loader', self.repo_path,
                             pipeline=self.pipeline)
        Path(block.file_path).write_text(textwrap.dedent(SAVE))
        self.pipeline = Pipeline.get(self.pipeline.uuid, repo_path=self.repo_path)
        self.marker = Path(self.repo_path) / f'{self.pipeline.uuid}.marker'
        self.addCleanup(self.marker.unlink, missing_ok=True)

    def schedule(self, kind=ScheduleType.API, variables=None):
        return PipelineSchedule.create(
            name=self.faker.unique.name(), pipeline_uuid=self.pipeline.uuid,
            schedule_type=kind, variables=variables, repo_path=self.repo_path,
        )

    def test_the_declaration_is_kept_in_metadata_yaml_and_checked_on_update(self):
        self.assertEqual(Pipeline.get(self.pipeline.uuid, repo_path=self.repo_path)
                         .variable_types, TYPES)
        with self.assertRaisesRegex(RunVariableError, 'has type'):
            asyncio.run(self.pipeline.update(dict(variable_types={'x': 'decimal'})))
        asyncio.run(self.pipeline.update(dict(variable_types={'x': 'integer'})))
        self.assertEqual(Pipeline.get(self.pipeline.uuid, repo_path=self.repo_path)
                         .variable_types, {'x': 'integer'})

    def test_trigger_pipeline_refuses_a_wrong_run_and_types_a_good_one(self):
        from mage_ai.orchestration.triggers.api import trigger_pipeline

        with self.assertRaises(RunVariableError) as caught:
            trigger_pipeline(self.pipeline.uuid, variables={'shift': 'far'})
        # metadata.yaml keeps the declaration sorted by name.
        self.assertEqual(caught.exception.problems, [
            'Variable region is required.',
            "Variable shift (number): 'far' is not a number.",
        ])
        run = trigger_pipeline(self.pipeline.uuid, variables={
            'region': 'us', 'day': '2026-12-01', 'shift': '2', 'marker': str(self.marker),
        })
        self.assertEqual(run.variables['shift'], 2)
        self.assertEqual(run.variables['region'], 'us')

    def test_the_api_refuses_a_run_with_a_400(self):
        from mage_ai.api.resources.PipelineRunResource import PipelineRunResource

        schedule = self.schedule(variables={'region': 'eu'})
        with self.assertRaises(ApiError) as caught:
            PipelineRunResource.create(
                dict(variables={'limit': 'ten'}), None, parent_model=schedule,
            )
        self.assertEqual(caught.exception.code, 400)
        self.assertIn("Variable limit (integer): 'ten' is not an integer.",
                      caught.exception.message)

    def test_api_triggers_check_their_caller_variables(self):
        from mage_ai.server.api.triggers import ApiTriggerPipelineHandler

        schedule = self.schedule()
        schedule.update(token='secret')
        handler = ApiTriggerPipelineHandler.__new__(ApiTriggerPipelineHandler)
        handler.request = type('Request', (), {
            'body': b'{"pipeline_run": {"variables": {"region": "asia"}}}',
            'headers': {},
        })()
        with self.assertRaises(ApiError) as caught:
            handler.post(str(schedule.id), 'secret')
        self.assertEqual(caught.exception.code, 400)
        self.assertIn("'asia' is not one of eu, us", caught.exception.message)

    def test_trigger_saves_check_their_variables(self):
        from mage_ai.api.resources.PipelineScheduleResource import _typed_variables

        with self.assertRaisesRegex(ApiError, 'Variable region is required'):
            _typed_variables(self.pipeline, ScheduleType.TIME, {})
        self.assertEqual(_typed_variables(self.pipeline, ScheduleType.API, {'limit': '5'}),
                         {'limit': 5})
        self.assertEqual(
            _typed_variables(self.pipeline, ScheduleType.TIME,
                             {'region': 'eu', 'note': 'kept'}),
            {'region': 'eu', 'note': 'kept'},
        )

    def test_global_variables_are_typed_on_save(self):
        self.pipeline.update_global_variable('limit', '25')
        self.assertEqual(Pipeline.get(self.pipeline.uuid, repo_path=self.repo_path)
                         .variables['limit'], 25)
        with self.assertRaisesRegex(RunVariableError, 'is not an integer'):
            self.pipeline.update_global_variable('limit', 'many')

    def test_a_scheduled_run_with_a_wrong_value_fails_before_any_block(self):
        from mage_ai.tests.orchestration.test_approvals import step

        schedule = self.schedule(ScheduleType.TIME, variables={'region': 'eu', 'day': 'x'})
        run = PipelineRun.create(
            pipeline_schedule_id=schedule.id, pipeline_uuid=self.pipeline.uuid,
            variables={'marker': str(self.marker)},
        )
        step(run)
        self.assertEqual(run.status, PipelineRun.PipelineRunStatus.FAILED)
        self.assertIn("Variable day (date): 'x' is not a date",
                      run.metrics['variables_error'])
        self.assertFalse(self.marker.exists())

    def test_a_scheduled_run_gets_typed_values(self):
        from mage_ai.tests.orchestration.test_approvals import step

        schedule = self.schedule(ScheduleType.TIME, variables={'region': 'eu'})
        run = PipelineRun.create(
            pipeline_schedule_id=schedule.id, pipeline_uuid=self.pipeline.uuid,
            variables={'marker': str(self.marker), 'shift': '3', 'day': '2026-12-01'},
        )
        step(run)
        self.assertEqual(run.status, PipelineRun.PipelineRunStatus.COMPLETED)
        self.assertEqual(self.marker.read_text(), "(3, 'eu', '2026-12-01')")

    def test_mage_run_refuses_wrong_variables(self):
        from typer.testing import CliRunner

        from mage_ai.cli.main import app

        with patch('mage_ai.data_preparation.executors.executor_factory.ExecutorFactory') \
                as executor:
            result = CliRunner().invoke(app, [
                'run', self.repo_path, self.pipeline.uuid, '--var', 'shift=7',
            ])
        self.assertEqual(result.exit_code, 2, result.output)
        self.assertIn("Variable shift (number): '7' is more than 5.",
                      ' '.join(result.output.split()))
        self.assertIn('Variable region is required.', ' '.join(result.output.split()))
        executor.get_pipeline_executor.assert_not_called()

    def test_openapi_describes_api_triggers_with_typed_variables(self):
        api = self.schedule(variables={'region': 'eu'})
        self.schedule(ScheduleType.TIME, variables={'region': 'us'})
        document = run_variables.openapi(self.pipeline, [api], server_url='/mage')
        self.assertEqual(document['openapi'], '3.1.0')
        self.assertEqual(document['servers'], [{'url': '/mage'}])
        self.assertEqual(list(document['paths']),
                         [f'/api/pipeline_schedules/{api.id}/api_trigger'])
        body = document['paths'][f'/api/pipeline_schedules/{api.id}/api_trigger']['post']
        variables = (body['requestBody']['content']['application/json']['schema']
                     ['properties']['pipeline_run']['properties']['variables'])
        self.assertEqual(variables['properties']['shift'],
                         {'type': 'number', 'minimum': 0, 'maximum': 5, 'default': 1})
        self.assertEqual(variables['properties']['region'],
                         {'enum': ['eu', 'us'], 'default': 'eu'})
        self.assertEqual(variables['properties']['day'], {'type': 'string', 'format': 'date'})
        self.assertNotIn('required', variables)
        self.assertNotIn('secret', str(document))

        without_default = run_variables.openapi(self.pipeline, [self.schedule()])
        schema = list(without_default['paths'].values())[0]['post']['requestBody']
        self.assertEqual(
            schema['content']['application/json']['schema']['properties']['pipeline_run']
            ['properties']['variables']['required'], ['region'],
        )

    def test_the_api_serves_the_openapi_document(self):
        from mage_ai.api.resources.PipelineOpenapiResource import (
            PipelineOpenapiResource,
        )

        api = self.schedule()
        with patch('mage_ai.api.resources.PipelineOpenapiResource.get_repo_path',
                   return_value=self.repo_path):
            resource = asyncio.run(PipelineOpenapiResource.member(self.pipeline.uuid, None))
            self.assertIn(f'/api/pipeline_schedules/{api.id}/api_trigger',
                          resource.model['document']['paths'])
            with self.assertRaises(ApiError):
                asyncio.run(PipelineOpenapiResource.member('missing_pipeline', None))

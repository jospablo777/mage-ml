"""
docs/guides/pipelines/typed-run-variables.mdx as written: the page's block and
declaration, taken from the page; the run form's message, `mage run` refusing and typing
values, `mage openapi`, and the API trigger's message are what the page shows.
"""
import contextlib
import io
import json
import re
import shlex
from pathlib import Path
from unittest.mock import patch

import yaml

from mage_ai.api.errors import ApiError
from mage_ai.data_preparation.models.block import Block
from mage_ai.data_preparation.models.pipeline import Pipeline
from mage_ai.data_preparation.models.triggers import ScheduleType
from mage_ai.orchestration.db.models.schedules import PipelineSchedule
from mage_ai.orchestration.run_variables import check, check_run, types_of
from mage_ai.tests.base_test import DBTestCase

PAGE = (Path(__file__).resolve().parents[3] / 'docs' / 'guides' / 'pipelines'
        / 'typed-run-variables.mdx')


def page_blocks(text):
    return {name: code + '\n' for name, code in
            re.findall(r'```(?:yaml|python) (\w+\.\w+)\n(.*?)\n```', text, re.DOTALL)}


def shown_after(text, command_start):
    """The command starting with command_start and the text block after it."""
    match = re.search(r'```bash\n(' + re.escape(command_start) + r'[^\n]*(?:\\\n[^\n]*)*)'
                      r'\n```\n\n(?:(?!```).)*?```text\n(.*?)\n```', text, re.DOTALL)
    return match.group(1), match.group(2)


class TypedRunVariablesTutorialTest(DBTestCase):
    def setUp(self):
        super().setUp()
        self.text = PAGE.read_text()
        code = page_blocks(self.text)
        self.assertEqual(set(code), {'top_products.py', 'variable_types.yaml'})
        self.code = code
        self.name = f'sales_report_{self.faker.unique.random_int()}'
        declared = yaml.safe_load(code['variable_types.yaml'])
        pipeline = Pipeline.create(self.name, repo_path=self.repo_path)
        pipeline.variables = declared['variables']
        pipeline.variable_types = declared['variable_types']
        pipeline.save()
        block = Block.create(f'{self.name}_top_products', 'data_loader', self.repo_path,
                             pipeline=pipeline)
        Path(block.file_path).write_text(code['top_products.py'])
        self.pipeline = Pipeline.get(self.name, repo_path=self.repo_path)

    def block_output(self, variables):
        namespace = dict(data_loader=lambda function: function)
        source = self.code['top_products.py'].replace(
            "if 'data_loader' not in globals():", 'if False:')
        exec(compile(source, 'top_products', 'exec'), namespace)
        printed = io.StringIO()
        with contextlib.redirect_stdout(printed):
            frame = namespace['top_products'](**variables)
        return printed.getvalue().strip(), frame

    def mage(self, command):
        from typer.testing import CliRunner

        from mage_ai.cli.main import app

        args = shlex.split(command.replace('\\\n', ' '))[1:]
        args = [self.repo_path if a == 'report_demo' else self.name if a == 'sales_report'
                else a for a in args]
        with patch('mage_ai.data_preparation.executors.executor_factory.ExecutorFactory') \
                as executor, \
                patch('mage_ai.cli.quality._approvals_setup', return_value=self.repo_path):
            result = CliRunner().invoke(app, args)
        return result, executor

    def test_the_run_form_names_the_missing_variables(self):
        message = re.search(r'the form says why:\n\n```text\n(.*?)\n```', self.text,
                            re.DOTALL).group(1)
        with self.assertRaises(Exception) as caught:
            check(types_of(self.pipeline), dict(self.pipeline.variables))
        self.assertEqual(str(caught.exception), message)
        self.assertIn('`80 is more than 50.`', self.text)
        with self.assertRaisesRegex(Exception, "'80' is more than 50"):
            check(types_of(self.pipeline), dict(top='80', region='eu', day='2026-12-01'))

    def test_mage_run_refuses_then_types_the_values(self):
        command, shown = shown_after(self.text, 'mage run report_demo sales_report --var region=as')
        result, executor = self.mage(command)
        self.assertEqual(result.exit_code, 2, result.output)
        self.assertEqual(' '.join(result.output.split()), shown)
        executor.get_pipeline_executor.assert_not_called()

        command, shown = shown_after(self.text, 'mage run report_demo sales_report --var region=u')
        result, executor = self.mage(command)
        self.assertEqual(result.exit_code, 0, result.output)
        variables = executor.get_pipeline_executor.return_value.execute.call_args.kwargs[
            'global_vars']
        self.assertEqual((variables['region'], variables['day'], variables['top']),
                         ('us', '2026-12-01', 3))
        printed, frame = self.block_output(variables)
        self.assertEqual(printed, shown)
        self.assertEqual(len(frame), 3)

    def test_openapi_and_the_api_trigger_as_the_page_shows(self):
        from mage_ai.server.api.triggers import ApiTriggerPipelineHandler

        schedule = PipelineSchedule.create(
            name='api', pipeline_uuid=self.name, schedule_type=ScheduleType.API,
            repo_path=self.repo_path, token='secret',
        )
        command, shown = shown_after(self.text, 'mage openapi')
        output = Path(self.repo_path) / 'sales_report.openapi.json'
        self.addCleanup(output.unlink, missing_ok=True)
        result, _ = self.mage(command.replace('sales_report.openapi.json', str(output)))
        self.assertEqual(result.exit_code, 0, result.output)
        self.assertEqual(result.output.strip(),
                         shown.replace('sales_report.openapi.json', str(output)))
        document = json.loads(output.read_text())
        body = document['paths'][f'/api/pipeline_schedules/{schedule.id}/api_trigger'][
            'post']['requestBody']['content']['application/json']['schema']
        variables = body['properties']['pipeline_run']['properties']['variables']
        self.assertEqual(variables['properties']['region']['enum'], ['eu', 'us'])
        self.assertEqual(variables['properties']['day'], {'type': 'string', 'format': 'date'})
        self.assertEqual(variables['properties']['top'],
                         {'type': 'integer', 'minimum': 1, 'maximum': 50, 'default': 10})
        self.assertEqual(sorted(variables['required']), ['day', 'region'])

        command, shown = shown_after(self.text, 'curl')
        sent = re.search(r"-d '(.*)'", command).group(1)
        handler = ApiTriggerPipelineHandler.__new__(ApiTriggerPipelineHandler)
        handler.request = type('Request', (), {'body': sent.encode(), 'headers': {}})()
        with self.assertRaises(ApiError) as caught:
            handler.post(str(schedule.id), 'secret')
        self.assertEqual(caught.exception.message, shown)

        good = json.loads(sent)['pipeline_run']['variables']
        good.update(day='2026-12-01', top='5')
        self.assertIn('"day": "2026-12-01", "top": "5"', self.text)
        self.assertEqual(check_run(self.pipeline, schedule.variables, good)['top'], 5)

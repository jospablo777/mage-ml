"""
Services on Spark (`engine: spark` in service.yaml): one streaming pipeline, checked as
Spark runs it, built as the Spark stream export, and deployed to the environment's target
with MAGE_SPARK_REMOTE and MAGE_SPARK_CHECKPOINT. integration_tests/spark deploys one.
"""
import shutil

from mage_ai.pipeline_services import definitions, deploy, lifecycle
from mage_ai.tests.pipeline_services.test_deploy import FakeDocker
from mage_ai.tests.pipeline_services.test_export_streams import (
    PRINT,
    StreamExportTestCase,
)


class SparkServiceTest(StreamExportTestCase):
    def service(self, name='orders-spark', **more):
        definitions.save_definition(self.repo_path, name, dict(
            pipelines=[self.pipeline.uuid], engine='spark', **more))
        self.addCleanup(shutil.rmtree, definitions.service_path(self.repo_path, name), True)
        return name

    def test_a_spark_service_checks_and_builds_as_a_spark_stream(self):
        self.stream()
        name = self.service()
        self.assertEqual(definitions.load_definition(self.repo_path, name)['engine'], 'spark')
        self.assertIn('engine: spark',
                      definitions.service_file(self.repo_path, name).read_text())

        result = lifecycle.check(self.repo_path, name)
        self.assertTrue(result.ok, result.problems)
        self.assertIn('MAGE_SPARK_REMOTE', result.report)

        folder = lifecycle.build(self.repo_path, name)
        self.assertEqual(sorted(p.name for p in folder.iterdir()), [
            'Dockerfile', 'README.md', 'plan.json', 'spark_runner.py', 'worker.py'])
        self.assertIn('ENV MAGE_SPARK_HEALTH_PORT=8080', (folder / 'Dockerfile').read_text())
        lock = lifecycle.read_lock(self.repo_path, name)
        self.assertEqual(lock['engine'], 'spark')
        # The build is the same for the same inputs.
        lifecycle.build(self.repo_path, name)
        self.assertEqual(lifecycle.read_lock(self.repo_path, name)['manifest_sha256'],
                         lock['manifest_sha256'])

    def test_what_spark_cannot_run_stops_the_check(self):
        self.stream()
        self.add('print', 'data_exporter', PRINT, language='yaml', upstream=[
            self.pipeline.get_block(f'{self.pipeline.uuid}_clean')])
        result = lifecycle.check(self.repo_path, self.service())
        self.assertFalse(result.ok)
        self.assertIn('is stdout; Spark writes Kafka', '\n'.join(result.problems))

    def test_a_spark_service_runs_one_pipeline_without_models(self):
        self.stream()
        with self.assertRaisesRegex(definitions.DefinitionError, 'runs one streaming pipeline'):
            definitions.save_definition(self.repo_path, 'two', dict(
                pipelines=[self.pipeline.uuid, 'other'], engine='spark'))
        with self.assertRaisesRegex(definitions.DefinitionError, 'engine is mage'):
            definitions.save_definition(self.repo_path, 'flink', dict(
                pipelines=[self.pipeline.uuid], engine='flink'))


class DockerNetworkTest(StreamExportTestCase):
    def test_a_deployment_joins_the_environments_network(self):
        docker = FakeDocker()
        target = deploy.DockerTarget(runner=docker, health=lambda port, timeout: True)
        target.deploy('shop', 'dev', 'mage-shop:1', 7005, {}, {}, network='lake_default')
        run = next(c for c in docker.commands if c[0] == 'run')
        self.assertEqual(run[run.index('--network') + 1], 'lake_default')

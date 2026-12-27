"""scripts/dev/prepush.py: the integration commands it prints name the services they need."""
import importlib.util
import unittest
from pathlib import Path
from unittest import mock

SPEC = importlib.util.spec_from_file_location(
    'prepush', Path(__file__).resolve().parents[2] / 'scripts' / 'dev' / 'prepush.py',
)
prepush = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(prepush)


class ServicesOfTest(unittest.TestCase):
    def test_a_folder_named_like_a_service_needs_that_service(self):
        self.assertEqual(prepush.services_of('postgres'), 'postgres')

    def test_a_folder_takes_the_databases_its_tests_use(self):
        # The ClickHouse and MySQL folders sync into PostgreSQL (postgres_settings): without
        # it, the command printed skipped those tests.
        clickhouse = prepush.services_of('clickhouse').split()
        self.assertEqual(clickhouse[0], 'clickhouse')
        self.assertIn('postgres', clickhouse)
        self.assertIn('postgres', prepush.services_of('mysql').split())
        self.assertEqual(prepush.services_of('db2'), 'db2')

    def test_other_folders_take_their_ci_groups_services(self):
        # It printed SERVICES="?" for them, a command that starts nothing useful.
        for folder in ('r', 's3', 'streaming'):
            with self.subTest(folder=folder):
                services = prepush.services_of(folder).split()
                self.assertNotIn('?', services)
                self.assertTrue(services)
        self.assertIn('minio', prepush.services_of('s3').split())
        # Without its catalog, every Iceberg test was skipped.
        self.assertIn('iceberg-rest', prepush.services_of('iceberg').split())

    def test_an_unknown_folder_says_so(self):
        self.assertEqual(prepush.services_of('no_such_folder'), '?')


class FoldersTest(unittest.TestCase):
    def test_clients_the_r_package_and_the_metadata_database_name_their_folders(self):
        # They named none, so their integration tests were not listed before a push.
        cases = {
            'mage_ai/data_preparation/models/block/r/mageml/R/sql.R': ['r'],
            'mage_ai/io/clickhouse.py': ['clickhouse'],
            'mage_ai/io/clickhouse_types.py': ['clickhouse'],
            'mage_ai/io/postgres.py': ['postgres'],
            'mage_ai/io/mysql.py': ['mysql'],
            'mage_ai/io/mssql.py': ['mssql'],
            'mage_ai/orchestration/db/database_manager.py': ['postgres', 'mysql'],
            # A dead-letter setting the exporter added stopped every such stream on Spark.
            'mage_ai/pipeline_services/export/pipelines.py': ['postgres', 'streaming', 'spark'],
            'mage_ai/pipeline_services/spark_stream.py': ['spark'],
        }
        for path, expected in cases.items():
            with self.subTest(path=path):
                self.assertEqual(prepush.folders([path]), expected)


class ExamplesTest(unittest.TestCase):
    def test_a_cli_change_runs_the_cli_examples(self):
        # The unit suite skips them outside CI: an example that failed was seen after a push.
        for path, expected in (('mage_ai/cli/examples.yaml', True),
                               ('rust/mageml_cli/src/args.rs', True),
                               ('mage_ai/io/postgres.py', False)):
            with self.subTest(path=path), \
                    mock.patch.object(prepush, 'changed', return_value=[path]), \
                    mock.patch.object(prepush, 'published_unchanged', return_value=True), \
                    mock.patch.object(prepush, 'run', return_value=True) as run:
                self.assertEqual(prepush.main([]), 0)
                ran = [call for call in run.call_args_list
                       if prepush.EXAMPLES_TEST in call.args[1]]
                self.assertEqual(bool(ran), expected)
                if ran:
                    self.assertEqual(ran[0].kwargs, {'MAGE_TEST_CLI_EXAMPLES': '1'})

import tempfile
import unittest
from pathlib import Path

import pyarrow.parquet as pq
from typer.testing import CliRunner

from mage_ai.cli.main import app


class ExamplesTest(unittest.TestCase):
    def test_retail_writes_the_same_shop_into_the_project(self):
        with tempfile.TemporaryDirectory() as project:
            result = CliRunner().invoke(app, ['examples', 'retail', project])

            self.assertEqual(result.exit_code, 0, result.output)
            self.assertIn('Wrote 2,000 customers and 30,300 order rows', result.output)
            folder = Path(project) / 'data' / 'shop'
            orders = pq.read_table(folder / 'orders.parquet')
            self.assertEqual(orders.num_rows, 30_300)
            self.assertEqual(
                orders.schema.names,
                ['order_id', 'customer_id', 'ordered_at', 'status', 'currency', 'amount',
                 'units'],
            )
            again = Path(project) / 'again'
            again.mkdir()
            CliRunner().invoke(app, ['examples', 'retail', str(again)])
            self.assertTrue(
                pq.read_table(again / 'data' / 'shop' / 'orders.parquet').equals(orders),
                'the data differs between two runs',
            )

    def test_a_missing_project_says_so(self):
        result = CliRunner().invoke(app, ['examples', 'retail', '/no/such/project'])

        self.assertEqual(result.exit_code, 1)
        self.assertIn('is not a folder', result.output)

    def test_commands_on_a_folder_that_is_no_project_say_so_and_write_nothing(self):
        # The CLI odd-input rerun (stage 3): with the project left to the current folder, a
        # folder that is no project, `examples stream` and `workers assign` went on and
        # made that folder a data folder and database before failing on another argument.
        import os

        folder = Path(tempfile.mkdtemp())
        before = sorted(p.name for p in folder.iterdir())
        for args in (['examples', 'stream', 'orders', str(folder)],
                     ['workers', 'assign', 'mage', 'example_pipeline', '--blocks', 'a',
                      '--project', str(folder)]):
            result = CliRunner().invoke(app, args)
            self.assertEqual(result.exit_code, 2, (args, result.output))
            self.assertIn('is not a MageML project', ' '.join(result.output.split()), args)
        self.assertEqual(sorted(p.name for p in folder.iterdir()), before)
        self.assertFalse(os.path.exists(os.path.join(folder, 'pipelines')))

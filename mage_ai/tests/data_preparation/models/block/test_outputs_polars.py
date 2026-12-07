import datetime as dt
import decimal
from unittest.mock import patch

import polars as pl

from mage_ai.data_preparation.models.block.outputs import format_output_data
from mage_ai.data_preparation.models.constants import DATAFRAME_SAMPLE_COUNT_PREVIEW
from mage_ai.tests.base_test import DBTestCase
from mage_ai.tests.factory import create_pipeline_with_blocks


class OutputPreviewTestCase(DBTestCase):
    def setUp(self):
        super().setUp()
        _, blocks = create_pipeline_with_blocks(
            self.faker.unique.name(), self.repo_path, return_blocks=True,
        )
        self.block = blocks[0]

    def preview(self, frame, **kwargs):
        with patch.object(type(self.block), 'get_analysis', return_value=None):
            output, _ = format_output_data(self.block, frame, 'output_0', **kwargs)
        return output


class PolarsOutputPreviewTest(OutputPreviewTestCase):
    """The preview of a Polars output that the notebook shows under a block."""

    def test_types_preview_as_json(self):
        frame = pl.DataFrame({
            'span': pl.Series([dt.timedelta(seconds=1.5), None]),
            'amount': pl.Series([decimal.Decimal('1.10'), None], dtype=pl.Decimal(10, 2)),
            'big': pl.Series([2**100, None], dtype=pl.Int128),
            'at': pl.Series([dt.datetime(2024, 1, 1, tzinfo=dt.timezone.utc), None]),
            'tags': [['a'], None],
            'raw': [b'\xff', None],
        })

        output = self.preview(frame)

        self.assertEqual(output['shape'], [2, 6])
        self.assertEqual(output['sample_data']['columns'], frame.columns)
        self.assertEqual(output['sample_data']['rows'], [
            # A decimal and an integer past 2**53 as exact text: the browser would round
            # them as numbers (I-993).
            ['PT1.5S', '1.10', str(2**100), '2024-01-01 00:00:00.000000+00:00', ['a'], '\\xff'],
            [None, None, None, None, None, None],
        ])

    def test_dates_after_the_year_9999(self):
        frame = pl.DataFrame({'at': [dt.datetime(2024, 1, 1)]}).with_columns(
            pl.datetime(10000, 1, 1).alias('far'),
        )

        output = self.preview(frame)

        self.assertEqual(
            output['sample_data']['rows'],
            [['2024-01-01 00:00:00.000000', '+10000-01-01 00:00:00.000000']],
        )

    def test_the_preview_holds_a_sample(self):
        """Every row was converted to Python and JSON for the preview."""
        frame = pl.DataFrame({'a': range(100_000)})

        output = self.preview(frame)

        self.assertEqual(len(output['sample_data']['rows']), DATAFRAME_SAMPLE_COUNT_PREVIEW)
        self.assertEqual(output['shape'], [100_000, 1])

    def test_a_failed_analysis_does_not_fail_the_preview(self):
        frame = pl.DataFrame({'a': [1, 2]})

        with patch.object(type(self.block), 'get_analysis', side_effect=OSError('gone')):
            output, _ = format_output_data(self.block, frame, 'output_0')

        self.assertEqual(output['shape'], [2, 1])


class PandasOutputPreviewTest(OutputPreviewTestCase):
    def test_bytes_preview_as_hex(self):
        """to_json decoded bytes as UTF-8 and failed on other bytes."""
        import pandas as pd

        frame = pd.DataFrame({'raw': [b'\xff', None], 'n': [1, 2]})

        output = self.preview(frame)

        self.assertEqual(output['sample_data']['rows'], [['\\xff', 1], [None, 2]])
        self.assertEqual(frame['raw'][0], b'\xff')

    def test_every_dtype_of_a_mixed_frame_previews(self):
        """
        I-973 (owner, 2026-12-07): a block returning a Period column (and 17 other dtypes)
        failed to preview, the request failed, and the editor hid the block. Each column
        shows; a Period as its text, missing values as missing.
        """
        import numpy as np
        import pandas as pd
        import pyarrow as pa

        rng = np.random.default_rng(42)
        n = 50
        stamps = pd.Timestamp('2026-01-01', tz='UTC') + pd.to_timedelta(
            rng.integers(0, 335 * 24 * 3600, n), unit='s')
        amount = np.round(rng.lognormal(3.5, 1.1, n), 2)
        frame = pd.DataFrame({
            'transaction_id': np.arange(n, dtype='int64'),
            'customer_id': pd.Series([f'C{i:06d}' for i in range(n)], dtype='str'),
            'event_ts': pd.Series(stamps).dt.as_unit('ms'),
            'session_duration': pd.to_timedelta(rng.exponential(240, n).round(), unit='s'),
            'billing_period': pd.Series(stamps.tz_convert(None).to_period('M')),
            'fee': pd.Series(amount * 0.029, dtype='Float64').mask(rng.random(n) < 0.2),
            'items_count': pd.Series(rng.poisson(2.0, n) + 1, dtype='Int16'),
            'is_verified': pd.Series(rng.random(n) < 0.7, dtype='boolean'),
            'channel': pd.Categorical(rng.choice(['web', 'pos'], n)),
            'country': pd.Series(rng.choice(['CR', 'MX'], n), dtype=pd.ArrowDtype(pa.string())),
            'amount_exact': pd.Series(pa.array(amount.astype(str)).cast(pa.decimal128(12, 2)),
                                      dtype=pd.ArrowDtype(pa.decimal128(12, 2))),
            'tags': pd.Series([['vpn', 'new_device'][: i % 3] for i in range(n)], dtype='object'),
        })
        frame.loc[0, 'billing_period'] = pd.NaT

        output = self.preview(frame)

        self.assertEqual(output['type'], 'table')
        rows = output['sample_data']['rows']
        columns = output['sample_data']['columns']
        period = columns.index('billing_period')
        self.assertIsNone(rows[0][period])
        self.assertEqual(rows[1][period], str(frame['billing_period'][1]))
        self.assertRegex(rows[1][period], r'^\d{4}-\d{2}$')
        self.assertEqual(rows[1][columns.index('transaction_id')], 1)

    def test_an_output_that_cannot_be_shown_says_so_instead_of_failing(self):
        """One output's preview failing no longer fails the request (I-973)."""
        import pandas as pd

        with patch('mage_ai.data_preparation.models.block.outputs.sample_rows',
                   side_effect=RuntimeError('unwritable')):
            output = self.preview(pd.DataFrame({'a': [1]}))

        self.assertEqual(output['type'], 'text')
        self.assertIn('could not be shown: RuntimeError: unwritable', output['text_data'])
        self.assertIn('It is stored', output['text_data'])

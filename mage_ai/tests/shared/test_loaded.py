"""
The scheduler and the CLI import no data library: pandas, Polars, NumPy, pyarrow, SciPy
and joblib cost the scheduler process about 110 MB of its 236 MB, and scheduling uses none
of them. Modules on those paths import them where used (mage_ai.shared.loaded).
"""
import json
import subprocess
import sys
import unittest

from mage_ai.shared import loaded

DATA_LIBRARIES = ('pandas', 'polars', 'numpy', 'pyarrow', 'scipy', 'joblib', 'sklearn')
# Monitoring imported when it is off cost about 30 MB more (New Relic brings grpc).
MONITORING = ('newrelic', 'sentry_sdk', 'grpc')


def modules_after(code: str) -> list:
    script = '\n'.join([
        'import json, sys',
        code,
        f'print(json.dumps(sorted(m for m in {DATA_LIBRARIES + MONITORING!r} '
        'if m in sys.modules)))',
    ])
    output = subprocess.run([sys.executable, '-c', script], capture_output=True, text=True,
                            timeout=300, check=True).stdout
    return json.loads(output.strip().splitlines()[-1])


class ImportsTest(unittest.TestCase):
    def test_the_scheduler_imports_no_data_library(self):
        self.assertEqual(modules_after(
            'import mage_ai.server.scheduler_manager\n'
            'from mage_ai.orchestration.job_manager import get_job_manager\n'
            'from mage_ai.orchestration.triggers.loop_time_trigger import LoopTimeTrigger\n'
            'import mage_ai.orchestration.queue.process_queue'
        ), [])

    def test_the_block_model_and_the_encoder_import_no_data_library(self):
        self.assertEqual(modules_after(
            'import mage_ai.data_preparation.models.block\n'
            'import mage_ai.shared.parsers'
        ), [])


class MonitoringOffTest(unittest.TestCase):
    def test_a_background_task_is_wrapped_only_with_new_relic_on(self):
        from unittest import mock

        from mage_ai.services import newrelic as monitoring

        def job():
            return 'ran'

        with mock.patch.object(monitoring, 'ENABLE_NEW_RELIC', False):
            self.assertIs(monitoring.background_task('worker-run', 'Task')(job), job)
        with mock.patch.object(monitoring, 'ENABLE_NEW_RELIC', True):
            wrapped = monitoring.background_task('worker-run', 'Task')(job)
        self.assertIsNot(wrapped, job)
        self.assertEqual(wrapped(), 'ran')
        self.assertEqual(wrapped.__name__, 'job')


class LoadedTest(unittest.TestCase):
    def test_type_checks(self):
        import numpy as np
        import pandas as pd
        import polars as pl

        frame = pd.DataFrame(dict(a=[1]))
        self.assertTrue(loaded.is_pandas_frame(frame))
        self.assertTrue(loaded.is_pandas_frame(frame, exact=True))
        self.assertFalse(loaded.is_pandas_frame(pl.DataFrame(dict(a=[1]))))
        self.assertTrue(loaded.is_polars_frame(pl.DataFrame(dict(a=[1]))))
        self.assertTrue(loaded.is_pandas_series(frame['a']))
        self.assertTrue(loaded.is_polars_series(pl.Series([1])))
        self.assertTrue(loaded.is_numpy_array(np.zeros(1)))
        self.assertFalse(loaded.is_numpy_array([0]))
        self.assertFalse(loaded.is_csr_matrix(np.zeros(1)))

    def test_a_lazy_module_imports_on_first_use(self):
        self.assertIs(loaded.lazy_module('json'), json)
        proxy = loaded._LazyModule('json')
        self.assertIs(proxy.dumps, json.dumps)
        self.assertIn('lazy module json', repr(proxy))

    def test_patching_through_a_lazy_module_patches_the_module(self):
        from unittest import mock

        proxy = loaded._LazyModule('json')
        with mock.patch.object(proxy, 'dumps', return_value='patched'):
            self.assertEqual(json.dumps(1), 'patched')
        self.assertEqual(json.dumps(1), '1')


if __name__ == '__main__':
    unittest.main()

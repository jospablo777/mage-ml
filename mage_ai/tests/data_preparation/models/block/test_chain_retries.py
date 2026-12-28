"""A compiled chain that fails runs again as the failed block's retry_config says (F-13)."""
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import patch

from mage_ai.data_preparation.models.block import plans

STEPS = [dict(block_uuid=name, code='', block_type='transformer') for name in 'abc']


class ChainRetriesTest(TestCase):
    def setUp(self):
        self.waits = []
        self.marked = []
        for target, replacement in (
            ('mage_ai.shared.stopping.pause', lambda s: self.waits.append(s) or True),
            ('mage_ai.data_preparation.models.block.plans._mark',
             lambda uuid, status, message: self.marked.append((uuid, status))),
        ):
            patcher = patch(target, side_effect=replacement)
            patcher.start()
            self.addCleanup(patcher.stop)

    def run_chain(self, failures, configs, retries=True):
        """Runs a chain whose attempts fail as listed (a block, an error or None)."""
        blocks = {name: SimpleNamespace(uuid=name, retry_config=configs.get(name))
                  for name in 'abc'}
        pipeline = SimpleNamespace(
            repo_config=SimpleNamespace(retry_config=None), retry_config=None,
            get_block=blocks.get)
        block = blocks['c']
        block.pipeline = pipeline
        self.block = block
        self.plans = []
        remaining = list(failures)

        def once(plan, _block, _partition=None):
            self.plans.append(plan)
            failed = remaining.pop(0) if remaining else None
            if isinstance(failed, Exception):
                raise failed
            if failed:
                raise plans.ChainFailure(f'{failed} failed', failed)
            return SimpleNamespace(outputs=['done'], tests=[], blocks=[])

        plan = plans.Plan('rust', STEPS, ['input'], [], dict(retry=dict(attempts=1)))
        with patch.object(plans, '_run_once', once), \
                plans.stage_context(None, None, retries=retries):
            return plans.run(plan, block).outputs

    def test_a_block_in_the_middle_is_tried_again_with_its_own_retries(self):
        outputs = self.run_chain(['a', 'a'], dict(a=dict(retries=3, delay=30)))
        self.assertEqual(outputs, ['done'])
        self.assertEqual(self.waits, [30, 60])
        # The same plan, with its inputs in memory, and no block run left as failed.
        self.assertEqual(len(self.plans), 3)
        self.assertIs(self.plans[0], self.plans[2])
        self.assertEqual(self.plans[2].global_vars['retry'], dict(attempts=3))
        self.assertEqual(self.marked, [])

    def test_the_last_block_does_not_lend_its_retries(self):
        with self.assertRaises(plans.ChainFailure) as caught:
            self.run_chain(['a'], dict(c=dict(retries=3)))
        self.assertEqual(self.waits, [])
        self.assertEqual(caught.exception.block_uuid, 'a')
        self.assertEqual(self.marked, [('a', 'FAILED'), ('b', 'CANCELLED')])

    def test_the_last_blocks_retries_run_here_and_not_again_outside(self):
        # Outside, the chain ran as two programs with the whole table between them.
        with self.assertRaises(plans.ChainFailure) as caught:
            self.run_chain(['c'] * 9, dict(c=dict(retries=2, delay=1)))
        self.assertEqual(self.waits, [1, 2])
        self.assertIs(caught.exception.retryable, False)

    def test_a_chain_that_does_not_compile_runs_once(self):
        from mage_ai.data_preparation.models.block.rust import RustBlockError

        with self.assertRaises(RustBlockError):
            self.run_chain([RustBlockError('no', retryable=False)] * 5, dict(c=dict(retries=2)))
        self.assertEqual(self.waits, [])

    def test_no_retries_outside_a_stage_or_with_no_retry(self):
        with self.assertRaises(plans.ChainFailure):
            self.run_chain(['a'], dict(a=dict(retries=3)), retries=False)
        self.assertEqual(self.waits, [])

    def test_never_retry_of_the_failed_block_ends_the_chain(self):
        cause = SimpleNamespace(error_message='HTTP 404 Not Found',
                                error_types=['httr2_http_404'])
        for entry in ('404', 'httr2_http_404'):
            failure = plans.ChainFailure('a failed\n\nR calls:\n...', 'a', True, cause)
            with self.assertRaises(plans.ChainFailure):
                self.run_chain([failure], dict(a=dict(retries=3, never_retry=[entry])))
        self.assertEqual(self.waits, [])

    def test_the_retries_of_each_block_are_kept_for_the_summary(self):
        self.run_chain(['a', 'b', 'a'], dict(a=dict(retries=3, delay=30),
                                             b=dict(retries=1, delay=7)))
        kept = self.block.chain_retries
        self.assertEqual({k: (v['attempts'], v['waited_seconds']) for k, v in kept.items()},
                         {'a': (3, 90), 'b': (2, 7)})

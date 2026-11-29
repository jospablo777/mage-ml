import asyncio
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from mage_ai.api.errors import ApiError
from mage_ai.api.resources.SparkStageAttemptResource import SparkStageAttemptResource
from mage_ai.api.resources.SparkThreadResource import SparkThreadResource


class SparkChildResourceTest(unittest.TestCase):
    def test_a_child_read_without_its_parent_says_which_parent(self):
        # GET /api/spark_threads failed on parent_model.id with an AttributeError.
        cases = [
            (SparkThreadResource.collection(None, None, None),
             'spark_threads are read under a spark_executor'),
            (SparkStageAttemptResource.collection(None, None, None),
             'spark_stage_attempts are read under a spark_stage'),
            (SparkStageAttemptResource.member('1', None),
             'spark_stage_attempts are read under a spark_stage'),
        ]
        for call, expected in cases:
            with self.subTest(expected):
                with self.assertRaises(ApiError) as caught:
                    asyncio.run(call)
                self.assertIn(expected, caught.exception.message)

    def test_a_child_reads_its_parents_id(self):
        api = SimpleNamespace(threads=AsyncMock(return_value=[]))
        with patch.object(SparkThreadResource, 'build_api', return_value=api), \
                patch.object(SparkThreadResource, 'build_result_set', return_value='set'):
            result = asyncio.run(SparkThreadResource.collection(
                None, None, None, parent_model=SimpleNamespace(id='7')))
        self.assertEqual(result, 'set')
        api.threads.assert_awaited_once_with(executor_id='7')

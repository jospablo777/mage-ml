"""
Block outputs in object storage (remote_variables_dir s3:// or gs://) make no folders on the
machine: each write of an output's resource usage made `s3:/<bucket>/...` folders in the
server's working directory, one for each block of each run (Linux campaign, L-108).
"""
import os
import shutil
import tempfile
import unittest
from unittest.mock import MagicMock

from mage_ai.data_preparation.models.variable import Variable
from mage_ai.data_preparation.storage.s3_storage import S3Storage
from mage_ai.system.models import ResourceUsage


class RemoteVariableTest(unittest.TestCase):
    def test_the_resource_usage_of_a_remote_output_makes_no_local_folder(self):
        work = tempfile.mkdtemp(prefix='remote_variable_')
        self.addCleanup(shutil.rmtree, work, True)
        self.addCleanup(os.chdir, os.getcwd())
        os.chdir(work)
        storage = MagicMock(spec=S3Storage)
        storage.path_exists.return_value = True

        variable = Variable(
            'output_0', 's3://bucket/variables/pipelines/p/.variables', 'load',
            partition='1/20261213T132110', storage=storage,
            resource_usage=ResourceUsage(size=10),
        )
        variable._Variable__write_resource_usage()

        self.assertEqual(os.listdir(work), [])
        storage.write_json_file.assert_called_once()

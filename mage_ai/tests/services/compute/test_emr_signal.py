"""
With Spark on, the compute service is AWS EMR only when the project means it (I-604): every
new project's metadata.yaml has the template's emr_config, and the editor's status poll
listed EMR clusters through boto3 every few seconds, with no AWS account.
"""
import os
import tempfile
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

from mage_ai.services.aws.emr import emr
from mage_ai.services.compute import models
from mage_ai.tests.base_test import TestCase

TEMPLATE = dict(models.TEMPLATE_EMR_CONFIG)


class EmrSignalTest(TestCase):
    def setUp(self):
        super().setUp()
        home = tempfile.mkdtemp()
        self.home = home
        variables = {name: '' for name in models.AWS_CREDENTIAL_VARIABLES}
        environment = patch.dict(os.environ, variables)
        environment.start()
        self.addCleanup(environment.stop)
        expand = patch.object(
            models.os.path, 'expanduser', side_effect=lambda p: p.replace('~', home, 1),
        )
        expand.start()
        self.addCleanup(expand.stop)

    def test_the_template_alone_is_not_emr(self):
        self.assertFalse(models.emr_intended(TEMPLATE))
        project = SimpleNamespace(spark_config={'spark_master': 'local'}, emr_config=TEMPLATE)
        service = models.ComputeService.build(project)
        self.assertNotEqual(type(service).__name__, 'AWSEMRComputeService')

    def test_settings_beyond_the_template_mean_emr(self):
        self.assertTrue(models.emr_intended(dict(TEMPLATE, ec2_key_name='mine')))
        self.assertTrue(models.emr_intended(dict(TEMPLATE, master_instance_type='m5.xlarge')))
        project = SimpleNamespace(
            spark_config={'spark_master': 'yarn'}, emr_config=dict(TEMPLATE, ec2_key_name='k'),
        )
        self.assertEqual(
            type(models.ComputeService.build(project)).__name__, 'AWSEMRComputeService',
        )

    def test_aws_credentials_mean_emr(self):
        with patch.dict(os.environ, {'AWS_PROFILE': 'work'}):
            self.assertTrue(models.emr_intended(TEMPLATE))
        os.makedirs(os.path.join(self.home, '.aws'))
        with open(os.path.join(self.home, '.aws', 'credentials'), 'w') as file:
            file.write('[default]\n')
        self.assertTrue(models.emr_intended(TEMPLATE))


class ClusterListTest(TestCase):
    def setUp(self):
        super().setUp()
        emr._cluster_lists.clear()
        self.addCleanup(emr._cluster_lists.clear)

    def test_a_list_is_reused_until_a_cluster_is_terminated(self):
        response = {'Clusters': []}
        with patch.object(emr, '_list_clusters', return_value=response) as listing:
            self.assertIs(emr.list_clusters(), response)
            self.assertIs(emr.list_clusters(), response)
            self.assertEqual(listing.call_count, 1)
            with patch.object(emr, 'get_aws_boto3_client', return_value=MagicMock()):
                emr.terminate_clusters(['j-1'])
            emr.list_clusters()
            self.assertEqual(listing.call_count, 2)

"""
The server status before sign-in: the app reads whether to sign in, and the server's paths,
process ids, scheduler and activity went to anyone who could reach it.
"""
import os
from unittest.mock import patch

from mage_ai.api.operations import constants
from mage_ai.tests.api.operations.test_base import BaseApiTestCase
from mage_ai.tests.factory import create_user


class StatusOperationTests(BaseApiTestCase):
    async def status(self, user):
        response = await self.build_operation(
            action=constants.LIST, resource='statuses', user=user,
        ).execute()
        self.assertNotIn('error', response, response)
        return response['statuses'][0]

    @patch('mage_ai.api.policies.BasePolicy.REQUIRE_USER_AUTHENTICATION', True)
    async def test_a_caller_who_has_not_signed_in_reads_whether_to_sign_in_only(self):
        public = await self.status(None)
        self.assertTrue(public['require_user_authentication'])
        self.assertIsNone(public.get('repo_path'))
        self.assertIsNone(public.get('server_process_id'))

        signed_in = await self.status(create_user(_owner=True))
        self.assertEqual(signed_in['repo_path'], self.repo_path)
        self.assertIsNotNone(signed_in['server_process_id'])

    async def test_outside_kubernetes_the_status_reads_no_kubeconfig(self):
        # load_config() is true only inside a pod; outside one it also read ~/.kube/config
        # and wrote its certificates to temporary files on every status request, for a
        # result that was not used.
        environment = {key: value for key, value in os.environ.items()
                       if key not in ('KUBERNETES_SERVICE_HOST', 'KUBE_NAMESPACE',
                                      'ECS_CLUSTER_NAME', 'GCP_PROJECT_ID')}
        with patch.dict('os.environ', environment, clear=True), \
                patch('mage_ai.cluster_manager.kubernetes.workload_manager.WorkloadManager'
                      '.load_config') as load_config:
            status = await self.status(create_user(_owner=True))
        load_config.assert_not_called()
        self.assertIsNone(status['instance_type'])

    async def test_inside_a_pod_the_status_names_kubernetes(self):
        with patch.dict('os.environ', {'KUBERNETES_SERVICE_HOST': '10.0.0.1'}), \
                patch('mage_ai.cluster_manager.kubernetes.workload_manager.WorkloadManager'
                      '.load_config', return_value=True):
            status = await self.status(create_user(_owner=True))
        self.assertEqual(status['instance_type'], 'k8s')

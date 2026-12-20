import os
from unittest.mock import MagicMock, patch

from kubernetes import client

from mage_ai.cluster_manager.constants import MAGE_CONTAINER_IMAGE_ENV_VAR
from mage_ai.cluster_manager.errors import ConfigurationError
from mage_ai.cluster_manager.kubernetes.workload_manager import WorkloadManager
from mage_ai.tests.base_test import TestCase


class WorkloadManagerTests(TestCase):
    def setUp(self):
        self.mock_core_client = MagicMock()
        self.mock_apps_client = MagicMock()
        self.mock_networking_client = MagicMock()
        # Patched for each test: set on the module, the mocks stayed for every later test.
        for name, mock in (
            ('CoreV1Api', self.mock_core_client),
            ('AppsV1Api', self.mock_apps_client),
            ('NetworkingV1Api', self.mock_networking_client),
        ):
            patcher = patch.object(client, name, MagicMock(return_value=mock))
            patcher.start()
            self.addCleanup(patcher.stop)

        self.workload_manager = WorkloadManager()

    def test_configure_pre_start(self):
        pre_start_script_path = os.path.join(self.repo_path, 'pre_start_test_script.py')
        with open(pre_start_script_path, 'w') as f:
            f.write(
                """
def get_custom_configs(config):
    current_env = config.get('env', [])
    current_env.append({
        'name': 'RANDOM_ENV_VAR',
        'value': 'HI HELLO',
    })
    config['env'] = current_env
    return config
"""
            )

        self.workload_manager.create_hooks_config_map(
            'test',
            pre_start_script_path=pre_start_script_path,
            mage_container_config={
                'name': 'test-container',
                'image': 'mageai/mageai:latest',
                'ports': [{'containerPort': 6789, 'name': 'web'}],
            },
        )
        self.mock_core_client.create_namespaced_config_map.assert_called_once()

        os.remove(pre_start_script_path)

    def test_configure_pre_start_invalid_wrong_function_name(self):
        pre_start_script_path = os.path.join(self.repo_path, 'pre_start_test_script.py')
        with open(pre_start_script_path, 'w') as f:
            f.write(
                """
def wrong_function_name(config):
    current_env = config.get('env', [])
    current_env.append({
        'name': 'RANDOM_ENV_VAR',
        'value': 'HI HELLO',
    })
    config['env'] = current_env
    return config
"""
            )
        with self.assertRaises(Exception) as context:
            self.workload_manager.create_hooks_config_map(
                'test',
                pre_start_script_path=pre_start_script_path,
                mage_container_config={
                    'name': 'test-container',
                    'image': 'mageai/mageai:latest',
                    'ports': [{'containerPort': 6789, 'name': 'web'}],
                },
            )
            self.assertTrue(
                'Could not find get_custom_configs function' in str(context.exception)
            )
            self.mock_core_client.create_namespaced_config_map.assert_not_called()

        os.remove(pre_start_script_path)

    def test_configure_pre_start_invalid_empty_container_config(self):
        pre_start_script_path = os.path.join(self.repo_path, 'pre_start_test_script.py')
        with open(pre_start_script_path, 'w') as f:
            f.write(
                """
def wrong_function_name(config):
    current_env = config.get('env', [])
    current_env.append({
        'name': 'RANDOM_ENV_VAR',
        'value': 'HI HELLO',
    })
    config['env'] = current_env
    return config
"""
            )
        with self.assertRaises(ConfigurationError) as context:
            self.workload_manager.create_hooks_config_map(
                'test',
                pre_start_script_path=pre_start_script_path,
                mage_container_config=dict(),
            )
            self.assertTrue(
                'The container config can not be empty' in str(context.exception)
            )
            self.mock_core_client.create_namespaced_config_map.assert_not_called()

        os.remove(pre_start_script_path)

    def test_get_url_from_ingress(self):
        # Set up test data
        ingress_name = 'example-ingress'
        workload_name = 'example-workload'

        # Mock the read_namespaced_ingress method to return a mock Ingress object
        mock_ingress = MagicMock()
        mock_ingress.spec.rules[0].host = 'example-host'
        mock_ingress.spec.tls = [MagicMock(hosts=['example-host'])]

        mock_path = MagicMock()
        mock_path.backend.service.name = f'{workload_name}-service'
        mock_path.path = '/example-path'
        mock_ingress.spec.rules[0].http.paths = [mock_path]
        self.mock_networking_client.read_namespaced_ingress.return_value = mock_ingress

        mock_workload_manager = WorkloadManager()

        # Call the function
        result = mock_workload_manager.get_url_from_ingress(ingress_name, workload_name)

        # Assert the expected result
        expected_result = 'https://example-host/example-path'
        self.assertEqual(result, expected_result)

        # Assert that the read_namespaced_ingress method was called with the correct arguments
        self.mock_networking_client.read_namespaced_ingress.assert_called_once_with(
            ingress_name, mock_workload_manager.namespace
        )

    def test_remove_backend_from_ingress(self):
        # Set up test data
        ingress_name = 'example-ingress'
        name = 'example'

        # The ingress as the API returns it: kubernetes 37 models validate their fields, so
        # paths are real paths, not mocks.
        def path(service, url):
            return client.V1HTTPIngressPath(
                path=url,
                path_type='Prefix',
                backend=client.V1IngressBackend(service=client.V1IngressServiceBackend(
                    name=service, port=client.V1ServiceBackendPort(number=6789),
                )),
            )

        mock_ingress = client.V1Ingress(spec=client.V1IngressSpec(rules=[client.V1IngressRule(
            host='example-host',
            http=client.V1HTTPIngressRuleValue(paths=[
                path(f'{name}-service', '/example-name'), path('other-service', '/other'),
            ]),
        )]))

        self.mock_networking_client.read_namespaced_ingress.return_value = mock_ingress

        mock_workload_manager = WorkloadManager()

        # Call the function
        mock_workload_manager.remove_service_from_ingress_paths(ingress_name, name)

        # Assert that read_namespaced_ingress and patch_namespaced_ingress were called
        # with the correct arguments
        self.mock_networking_client.read_namespaced_ingress.assert_called_once_with(
            ingress_name, mock_workload_manager.namespace
        )
        self.mock_networking_client.patch_namespaced_ingress.assert_called_once_with(
            ingress_name, mock_workload_manager.namespace, mock_ingress
        )

        # Assert that the backend with the specified name was removed
        self.assertEqual(len(mock_ingress.spec.rules[0].http.paths), 1)
        self.assertEqual(
            mock_ingress.spec.rules[0].http.paths[0].backend.service.name,
            'other-service',
        )

    def test_get_container_image_from_the_server_pod(self):
        self.workload_manager.pod_config = client.V1Pod(
            spec=client.V1PodSpec(
                containers=[client.V1Container(name='mage-server', image='registry/mage:1.2.3')],
            ),
        )

        self.assertEqual(
            self.workload_manager.get_container_image(),
            'registry/mage:1.2.3',
        )

    def test_get_container_image_from_the_environment(self):
        self.workload_manager.pod_config = None

        with patch.dict(os.environ, {MAGE_CONTAINER_IMAGE_ENV_VAR: 'registry/mage:4.5.6'}):
            self.assertEqual(
                self.workload_manager.get_container_image(),
                'registry/mage:4.5.6',
            )

    def test_get_container_image_without_a_source(self):
        self.workload_manager.pod_config = None

        with patch.dict(os.environ, {MAGE_CONTAINER_IMAGE_ENV_VAR: ''}):
            with self.assertRaises(ConfigurationError):
                self.workload_manager.get_container_image()

    def stateful_set(self, container_config: str = None):
        from mage_ai.cluster_manager.config import KubernetesWorkspaceConfig

        pod_config = MagicMock()
        pod_config.spec.to_dict.return_value = {}
        pod_config.metadata.labels = {}
        self.workload_manager.pod_config = pod_config
        with patch.object(
            self.workload_manager, 'get_container_image', return_value='registry/mage:1',
        ):
            self.workload_manager.create_workload(
                'ws', KubernetesWorkspaceConfig(container_config=container_config),
            )
        return self.mock_apps_client.create_namespaced_stateful_set.call_args[0][1]

    def test_a_workspace_pod_waits_for_the_shutdown_watchdog(self):
        """
        L-277: a workspace is a MageML server. Killed 10 s after SIGTERM, a stuck shutdown
        never reached the watchdog (30 s) that prints its threads' stacks.
        """
        for env, seconds in (
            (None, 40),
            ('60', 70),
            ('0', 10),
            ('not a number', 40),
        ):
            with self.subTest(env=env):
                self.mock_apps_client.reset_mock()
                config = None
                if env is not None:
                    config = (
                        'env:\n- name: MAGE_SHUTDOWN_TIMEOUT_SECONDS\n'
                        f"  value: '{env}'\n"
                    )
                spec = self.stateful_set(config)['spec']['template']['spec']
                self.assertEqual(spec['terminationGracePeriodSeconds'], seconds)

    def test_a_workspace_from_a_server_outside_a_pod_takes_the_image_from_the_environment(self):
        """
        L-279: outside a pod (no pod to read) the workspace image comes from the environment,
        but creating the workspace then read the missing pod's labels and failed.
        """
        from mage_ai.cluster_manager.config import KubernetesWorkspaceConfig

        self.workload_manager.pod_config = None
        with patch.dict(os.environ, {MAGE_CONTAINER_IMAGE_ENV_VAR: 'registry/mage:2'}):
            self.workload_manager.create_workload('ws', KubernetesWorkspaceConfig())

        stateful_set = self.mock_apps_client.create_namespaced_stateful_set.call_args[0][1]
        template = stateful_set['spec']['template']
        self.assertEqual(template['metadata']['labels'], {'app': 'ws'})
        self.assertEqual(template['spec']['containers'][0]['image'], 'registry/mage:2')

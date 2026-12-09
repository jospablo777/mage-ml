import os
import tempfile
import unittest
from unittest.mock import patch

from mage_ai.cluster_manager.aws import ecs_task_manager
from mage_ai.cluster_manager.aws.ecs_task_manager import EcsTaskManager


class EcsTaskManagerTest(unittest.TestCase):
    def test_a_workspace_answers_on_every_interface_of_its_task(self):
        # mage start answers on localhost unless told otherwise, and a custom image may not
        # say it is a container: the workspace's port would reach nothing.
        main_task = {
            'cpu': '1024', 'lastStatus': 'RUNNING', 'memory': '2048', 'tags': [],
            'taskArn': 'arn:main',
        }
        interface = {'Groups': [{'GroupId': 'sg-1'}], 'SubnetId': 'subnet-1'}
        with tempfile.TemporaryDirectory() as folder:
            previous = os.getcwd()
            os.chdir(folder)
            self.addCleanup(os.chdir, previous)
            manager = EcsTaskManager('workspaces')
            with patch.object(ecs_task_manager, 'get_aws_boto3_client'), \
                    patch.object(ecs_task_manager, 'list_tasks', return_value=[main_task]), \
                    patch.object(ecs_task_manager, 'list_services', return_value=[]), \
                    patch.object(ecs_task_manager, 'run_task') as run_task, \
                    patch.object(EcsTaskManager, '_EcsTaskManager__get_network_interfaces',
                                 return_value={'arn:main': interface}):
                manager.create_task('shop', 'task-definition', 'mage')
        self.assertEqual(run_task.call_args.args[0], 'mage start shop --host 0.0.0.0')

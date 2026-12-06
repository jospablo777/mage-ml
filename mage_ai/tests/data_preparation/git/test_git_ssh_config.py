"""
A CodeCommit remote over SSH: ~/.ssh/config was written whole at every Git setup, the user's
own SSH settings replaced by one Host block (I-924). MageML's git commands now get the user
from their SSH command; the file is written only when there is none (a new container).
"""
import os
import shlex
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from mage_ai.data_preparation.git import utils


def settings(**kwargs):
    return SimpleNamespace(**dict(dict(
        remote_repo_link='git-codecommit.us-east-1.amazonaws.com/v1/repos/shop',
        username='APKAEIBAERJR2EXAMPLE', ssh_public_key_secret_name=None,
        ssh_private_key_secret_name=None), **kwargs))


class SshConfigTest(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.ssh = folder.name
        patcher = patch.object(utils, 'DEFAULT_SSH_KEY_DIRECTORY', self.ssh)
        patcher.start()
        self.addCleanup(patcher.stop)

    def test_the_users_ssh_config_is_kept(self):
        config = Path(self.ssh, 'config')
        config.write_text('Host work\n  HostName work.example.com\n  User me\n')
        with patch.object(utils, 'get_settings_value', return_value=None):
            utils.create_ssh_keys(settings(), '/project', overwrite=True)
        self.assertEqual(config.read_text(), 'Host work\n  HostName work.example.com\n  User me\n')

    def test_a_new_container_gets_the_codecommit_block(self):
        with patch.object(utils, 'get_settings_value', return_value=None):
            utils.create_ssh_keys(settings(), '/project')
        text = Path(self.ssh, 'config').read_text()
        self.assertIn('Host git-codecommit.us-east-1.amazonaws.com', text)
        self.assertIn('User APKAEIBAERJR2EXAMPLE', text)

    def test_the_ssh_command_carries_the_key_and_the_codecommit_user(self):
        command = utils.ssh_command(settings(), '/keys/with space/id_rsa')
        self.assertEqual(shlex.split(command), ['ssh', '-i', '/keys/with space/id_rsa', '-o',
                                                'User=APKAEIBAERJR2EXAMPLE'])
        github = utils.ssh_command(settings(remote_repo_link='git@github.com:me/shop.git'),
                                   os.path.join(self.ssh, 'id_rsa'))
        self.assertEqual(shlex.split(github), ['ssh', '-i', os.path.join(self.ssh, 'id_rsa')])

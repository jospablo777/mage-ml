import os
from unittest import mock

from typer.testing import CliRunner

from mage_ai.cli.main import app
from mage_ai.tests.base_test import TestCase

runner = CliRunner()


@mock.patch('mage_ai.server.server.start_server')
class StartTests(TestCase):
    def tests_start_with_no_arguments(self, mock_start_sever):
        result = runner.invoke(app, ['start'])
        mock_start_sever.assert_called_once_with(
            host=None,
            port='6789',
            project=os.getcwd(),
            manage=False,
            dbt_docs=False,
            instance_type='server_and_scheduler',
            project_type='standalone',
            cluster_type=None,
            project_uuid=None,
        )
        assert result.exit_code == 0

    def test_start_with_host(self, mock_start_sever):
        result = runner.invoke(app, ['start', '--host', '127.0.0.1'])
        mock_start_sever.assert_called_once_with(
            host='127.0.0.1',
            port='6789',
            project=os.getcwd(),
            manage=False,
            dbt_docs=False,
            instance_type='server_and_scheduler',
            project_type='standalone',
            cluster_type=None,
            project_uuid=None,
        )
        assert result.exit_code == 0

    def test_start_with_port(self, mock_start_sever):
        result = runner.invoke(app, ['start', '--port', '8000'])
        mock_start_sever.assert_called_once_with(
            host=None,
            port='8000',
            project=os.getcwd(),
            manage=False,
            dbt_docs=False,
            instance_type='server_and_scheduler',
            project_type='standalone',
            cluster_type=None,
            project_uuid=None,
        )
        assert result.exit_code == 0

    @mock.patch('mage_ai.cli.main.os.path.realpath')
    def test_start_with_project_path(self, mock_realpath, mock_start_sever):
        # The path is resolved (L-048): a project opened through a link is its real folder.
        # The patch replaces os.path.realpath for the whole process: other callers pass
        # strict=, and a stand-in without it failed the start once a test before had made a
        # module that calls it that way load (seen with the CLI secrets tests).
        mock_realpath.side_effect = lambda path, *args, **kwargs: path
        result = runner.invoke(app, ['start', 'my_mage_project'])
        mock_start_sever.assert_called_once_with(
            host=None,
            port='6789',
            project='my_mage_project',
            manage=False,
            dbt_docs=False,
            instance_type='server_and_scheduler',
            project_type='standalone',
            cluster_type=None,
            project_uuid=None,
        )
        assert result.exit_code == 0

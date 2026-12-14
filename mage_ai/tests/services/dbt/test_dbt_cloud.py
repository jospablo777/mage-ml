from unittest import TestCase
from unittest.mock import patch

from mage_ai.services.dbt.dbt import DbtCloudClient


class DbtCloudClientTest(TestCase):
    def test_a_job_run_is_sent_with_the_branch_and_sha_asked_for(self):
        client = DbtCloudClient(dict(account_id=7, api_token='token'))
        with patch.object(client, 'make_request', return_value={'data': {'id': 1}}) as request:
            client.trigger_job_run(
                12, git_branch='release', git_sha='abc123', poll_status=False,
            )
        path = request.call_args.args[0]
        payload = request.call_args.kwargs['payload']
        self.assertEqual(path, '/7/jobs/12/run')
        self.assertEqual((payload['git_branch'], payload['git_sha']), ('release', 'abc123'))

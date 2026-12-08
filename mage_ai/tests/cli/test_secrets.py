"""
`mage secrets` (mage_ai/cli/secret_commands.py, CLI4): set reads the value from standard input, the
prompt or --value and replaces a secret of the same name; list shows names and times, never
values; delete asks first. And delete_secret's fallback for secrets set before key ids.
"""
import json
import os
import shutil
import tempfile
from unittest.mock import patch

from cryptography.fernet import Fernet
from typer.testing import CliRunner

from mage_ai.cli.main import app
from mage_ai.data_preparation.shared.secrets import (
    _get_encryption_key,
    delete_secret,
    get_secret_value,
)
from mage_ai.orchestration.constants import Entity
from mage_ai.orchestration.db.models.secrets import Secret
from mage_ai.tests.base_test import DBTestCase


class SecretsCliTest(DBTestCase):
    def setUp(self):
        super().setUp()
        # Keys go under the data folder, the working directory in tests: a folder of this
        # test's own, not the repository's.
        data = tempfile.mkdtemp(prefix='cli_secrets_')
        self.addCleanup(shutil.rmtree, data, True)
        environ = patch.dict(os.environ, MAGE_DATA_DIR=data)
        environ.start()
        self.addCleanup(environ.stop)
        self.runner = CliRunner()
        self.name = f'cli_token_{abs(hash(self._testMethodName)) % 10 ** 8}'
        self.addCleanup(delete_secret, self.name, suppress_warning=True)

    def cli(self, *args, **kwargs):
        return self.runner.invoke(app, ['secrets', *args], catch_exceptions=False, **kwargs)

    def test_set_list_replace_and_delete(self):
        answer = self.cli('set', self.repo_path, self.name, input='s3cret-value\n')
        self.assertEqual(answer.exit_code, 0, answer.output)
        self.assertIn(f'Set secret {self.name} (12 characters)', answer.output)
        self.assertNotIn('s3cret-value', answer.output)
        self.assertEqual(get_secret_value(self.name), 's3cret-value')

        listed = self.cli('list', self.repo_path)
        self.assertEqual(listed.exit_code, 0, listed.output)
        self.assertIn(self.name, listed.output)
        self.assertNotIn('s3cret', listed.output)
        rows = json.loads(self.cli('list', self.repo_path, '--json').output)['secrets']
        self.assertIn(self.name, [row['name'] for row in rows])
        self.assertNotIn('value', json.dumps(rows))

        again = self.cli('set', self.repo_path, self.name, '--value', 'other')
        self.assertEqual(again.exit_code, 0, again.output)
        self.assertIn(f'Replaced secret {self.name}', again.output)
        self.assertIn("stays in the shell's history", again.output)
        self.assertEqual(get_secret_value(self.name), 'other')
        self.assertEqual(
            sum(1 for s in Secret.query.filter(Secret.name == self.name)), 1)

        declined = self.cli('delete', self.repo_path, self.name, input='n\n')
        self.assertEqual(declined.exit_code, 1)
        self.assertEqual(get_secret_value(self.name), 'other')
        deleted = self.cli('delete', self.repo_path, self.name, '--yes')
        self.assertEqual(deleted.exit_code, 0, deleted.output)
        self.assertIsNone(get_secret_value(self.name, suppress_warning=True))

    def test_bad_names_empty_values_and_unknown_secrets_say_so(self):
        for name, value, expected in [
            (' padded ', 'x', 'is not a name'),
            (self.name, '', 'is empty'),
        ]:
            with self.subTest(name=name):
                answer = self.cli('set', self.repo_path, name, '--value', value)
                self.assertEqual(answer.exit_code, 2, answer.output)
                self.assertIn(expected, answer.output)
        self.cli('set', self.repo_path, self.name, input='v\n')
        missing = self.cli('delete', self.repo_path, self.name + 'x', '--yes')
        self.assertEqual(missing.exit_code, 4)
        self.assertIn(f'Did you mean: {self.name}', missing.output)

    def test_a_secret_set_before_key_ids_is_deleted(self):
        key, _ = _get_encryption_key(Entity.GLOBAL)
        if not key:
            self.cli('set', self.repo_path, self.name + '_seed', input='seed\n')
            self.addCleanup(delete_secret, self.name + '_seed', suppress_warning=True)
            key, _ = _get_encryption_key(Entity.GLOBAL)
        from mage_ai.data_preparation.models.project import Project

        Secret(
            name=self.name,
            value=Fernet(key).encrypt(b'old').decode('utf-8'),
            key_uuid=None,
            repo_name=Project().repo_path_for_database_query('secrets')[0],
        ).save()
        delete_secret(self.name)
        self.assertIsNone(Secret.query.filter(Secret.name == self.name).first())

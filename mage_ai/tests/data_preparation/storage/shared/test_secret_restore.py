"""
A database restored without the data folder's secrets/ (or with another one) read every
secret as missing: "Could not find secret value", and the block failed later on a refused
login or an empty value (L-294). The warning now says the secret is stored and why it
cannot be read.
"""
import io
import os
import shutil
import tempfile
from contextlib import redirect_stdout
from unittest.mock import patch

from mage_ai.data_preparation.shared.secrets import (
    create_secret,
    get_secret_value,
    get_secrets_dir,
)
from mage_ai.orchestration.constants import Entity
from mage_ai.orchestration.db.models.secrets import Secret
from mage_ai.tests.base_test import DBTestCase


class SecretRestoreTest(DBTestCase):
    def setUp(self):
        super().setUp()
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.data = folder.name
        patcher = patch('mage_ai.data_preparation.shared.secrets.get_data_dir',
                        return_value=self.data)
        patcher.start()
        self.addCleanup(patcher.stop)
        Secret.query.delete()
        create_secret('warehouse_password', 's3cret')
        # Where the key is, as get_secrets_dir finds it (each test worker has its own).
        self.secrets = get_secrets_dir(Entity.GLOBAL)

    def read(self):
        printed = io.StringIO()
        with redirect_stdout(printed):
            value = get_secret_value('warehouse_password')
        return value, printed.getvalue()

    def test_a_stored_secret_reads(self):
        self.assertEqual(self.read()[0], 's3cret')

    def test_a_missing_key_is_named(self):
        shutil.rmtree(self.secrets)
        value, printed = self.read()
        self.assertIsNone(value)
        self.assertIn('the key it was encrypted with is missing', printed)
        self.assertIn('Restore the secrets folder', printed)

    def test_another_key_is_named(self):
        shutil.rmtree(self.secrets)
        create_secret('other', 'value')  # a new key, as a server restored without secrets/ makes
        value, printed = self.read()
        self.assertIsNone(value)
        self.assertIn('encrypted with another key', printed)

    def test_a_secret_never_stored_says_only_that(self):
        printed = io.StringIO()
        with redirect_stdout(printed):
            get_secret_value('never_set')
        self.assertNotIn('It is stored', printed.getvalue())

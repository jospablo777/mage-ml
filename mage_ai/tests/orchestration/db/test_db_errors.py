import os
import tempfile
import unittest

from sqlalchemy import text
from sqlalchemy.exc import OperationalError

from mage_ai.orchestration import db


class QueryErrorTest(unittest.TestCase):
    def test_a_failed_query_does_not_show_its_values(self):
        # A locked database showed the editor the query's parameters, a session token among
        # them when the failed query was the token lookup.
        with tempfile.TemporaryDirectory() as folder:
            engine = db._create_engine(f'sqlite:///{os.path.join(folder, "mage-ai.db")}')
            self.addCleanup(engine.dispose)
            with engine.connect() as connection, self.assertRaises(OperationalError) as failed:
                connection.execute(
                    text('SELECT id FROM oauth2_access_token WHERE token = :token'),
                    dict(token='session-token-of-a-user'),
                )
        self.assertNotIn('session-token-of-a-user', str(failed.exception))
        self.assertIn('oauth2_access_token', str(failed.exception))

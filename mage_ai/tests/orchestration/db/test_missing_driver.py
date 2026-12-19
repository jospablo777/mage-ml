import os
import subprocess
import sys
import unittest

from mage_ai.orchestration.db import missing_driver_message

# The metadata database module with psycopg2 hidden, as in an install without
# mage-ml[postgres].
WITHOUT_PSYCOPG2 = '''
import sys
sys.modules['psycopg2'] = None
try:
    import mage_ai.orchestration.db
except ModuleNotFoundError as error:
    print(type(error).__name__, error)
'''


class MissingDriverTest(unittest.TestCase):
    def test_a_postgresql_url_without_its_driver_names_the_extra(self):
        # Not the unit tests' environment, which makes the module use a SQLite file.
        env = {k: v for k, v in os.environ.items() if k != 'ENV'}
        env['MAGE_DATABASE_CONNECTION_URL'] = (
            'postgresql+psycopg2://postgres:secret@127.0.0.1:1/meta')
        found = subprocess.run(
            [sys.executable, '-c', WITHOUT_PSYCOPG2],
            capture_output=True, text=True, timeout=120, env=env,
        )
        self.assertIn(
            'MissingDatabaseDriver MAGE_DATABASE_CONNECTION_URL is a postgresql URL, and its '
            'driver (psycopg2) is not installed: install mage-ml[postgres].',
            found.stdout, found.stderr[-2000:])

    def test_the_extra_is_the_one_that_installs_the_driver(self):
        for url, module, install in [
            ('postgresql+psycopg2://u:p@h/db', 'psycopg2', 'mage-ml[postgres]'),
            ('mysql+mysqlconnector://u:p@h/db', 'mysql.connector', 'mage-ml[mysql]'),
            # mage-ml[mysql] installs mysql-connector-python, not PyMySQL.
            ('mysql+pymysql://u:p@h/db', 'pymysql', 'pymysql'),
            ('mssql+pymssql://u:p@h/db', 'pymssql', 'mage-ml[mssql]'),
            ('mssql+pyodbc://u:p@h/db', 'pyodbc', 'mage-ml[mssql-odbc]'),
            ('oracle+oracledb://u:p@h/db', 'oracledb', 'oracledb'),
        ]:
            self.assertTrue(
                missing_driver_message(url, module).endswith(f'install {install}.'), url)

    def test_db_copy_to_a_database_without_its_driver_names_the_extra(self):
        from unittest.mock import patch

        from mage_ai.orchestration.db.copy import CopyError, copy_database

        with patch.dict(sys.modules, {'psycopg2': None}):
            with self.assertRaisesRegex(CopyError, (
                r'^--to is a postgresql URL, and its driver \(psycopg2\) is not installed: '
                r'install mage-ml\[postgres\]\.$'
            )):
                copy_database('sqlite://', 'postgresql+psycopg2://u:p@127.0.0.1:1/x',
                              say=lambda _: None)

    def test_the_module_sqlalchemy_reports_for_mysql_connector(self):
        from unittest.mock import patch

        from mage_ai.orchestration.db.copy import CopyError, copy_database

        with patch.dict(sys.modules, {'mysql': None, 'mysql.connector': None}):
            with self.assertRaisesRegex(CopyError, r'install mage-ml\[mysql\]\.$'):
                copy_database('sqlite://', 'mysql+mysqlconnector://u:p@127.0.0.1:1/x',
                              say=lambda _: None)

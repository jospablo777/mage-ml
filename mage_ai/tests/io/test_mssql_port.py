from unittest.mock import patch

from mage_ai.io import mssql
from mage_ai.io.mssql import MSSQL
from mage_ai.tests.base_test import TestCase


def client(host='db.example.com', port=1433):
    return MSSQL(
        database='sales', host=host, password='secret', user='mage', port=port,
        driver='ODBC Driver 18 for SQL Server',
    )


class MSSQLPortTests(TestCase):
    def setUp(self):
        super().setUp()
        # The ODBC driver of these clients counts as installed: their connection strings.
        installed = patch.object(mssql, 'odbc_driver_installed', return_value=True)
        installed.start()
        self.addCleanup(installed.stop)

    def test_the_port_reaches_the_connection_string(self):
        self.assertIn('SERVER=db.example.com,14330;', client(port=14330).connection_string)
        self.assertIn('SERVER=db.example.com,1433;', client().connection_string)

    def test_a_port_or_instance_in_the_server_wins(self):
        self.assertIn('SERVER=db.example.com,1444;',
                      client(host='db.example.com,1444', port=14330).connection_string)
        self.assertIn('SERVER=db\\SQLEXPRESS;',
                      client(host='db\\SQLEXPRESS').connection_string)

    def test_the_port_reaches_the_export_engine(self):
        with patch('mage_ai.io.mssql.create_engine') as create_engine:
            create_engine.side_effect = RuntimeError('stop')
            with self.assertRaises(RuntimeError):
                client(port=14330).upload_dataframe_fast(
                    None, schema_name='dbo', table_name='t',
                )
        url = create_engine.call_args[0][0]
        self.assertEqual((url.host, url.port), ('db.example.com', 14330))


class MSSQLDriverTests(TestCase):
    def test_pymssql_is_the_default(self):
        self.assertTrue(MSSQL(database='d', host='h', password='p', user='u').uses_pymssql)
        self.assertEqual(
            MSSQL(database='d', host='h', password='p', user='u', driver='pymssql').placeholder,
            '%s',
        )

    def test_an_odbc_driver_that_is_not_installed_falls_back_to_pymssql(self):
        with patch.object(mssql, 'odbc_driver_installed', return_value=False):
            client = MSSQL(database='d', host='h', password='p', user='u',
                           driver='ODBC Driver 18 for SQL Server')
            self.assertTrue(client.uses_pymssql)
        with patch.object(mssql, 'odbc_driver_installed', return_value=True):
            client = MSSQL(database='d', host='h', password='p', user='u',
                           driver='ODBC Driver 18 for SQL Server')
            self.assertFalse(client.uses_pymssql)
            self.assertEqual(client.placeholder, '?')

    def test_without_pyodbc_no_odbc_driver_is_installed(self):
        with patch.dict('sys.modules', {'pyodbc': None}):
            self.assertFalse(mssql.odbc_driver_installed('ODBC Driver 18 for SQL Server'))

    def test_a_missing_pymssql_names_the_extra(self):
        client = MSSQL(database='d', host='h', password='p', user='u', verbose=False)
        with patch.dict('sys.modules', {'pymssql': None}):
            with self.assertRaisesRegex(ImportError, r'mage-ml\[mssql\]'):
                client.open()

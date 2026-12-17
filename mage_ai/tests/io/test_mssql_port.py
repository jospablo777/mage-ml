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


class MSSQLNativeExportTests(TestCase):
    def client(self):
        return MSSQL(database='d', host='h', password='p', user='u', driver='pymssql',
                     verbose=False)

    def test_without_the_native_client_sqlalchemy_writes(self):
        import pandas as pd

        client = self.client()
        frame = pd.DataFrame({'id': [1]})
        with patch.object(MSSQL, '_MSSQL__native_connection', side_effect=RuntimeError('no')), \
                patch('mage_ai.io.mssql.create_engine') as create_engine:
            create_engine.side_effect = RuntimeError('sqlalchemy')
            with self.assertRaisesRegex(RuntimeError, 'sqlalchemy'):
                client.upload_dataframe_fast(frame, 'dbo', 't')

    def test_a_missing_table_is_created_under_a_lock_an_existing_one_takes_none(self):
        """L-222: exports that found no table at once each ran CREATE TABLE."""
        import pandas as pd

        frame = pd.DataFrame({'id': [1]})
        for exists in (False, True):
            with self.subTest(exists=exists):
                client = self.client()
                native = patch.object(MSSQL, '_MSSQL__native_connection').start()
                self.addCleanup(patch.stopall)
                patch.object(MSSQL, 'table_exists', return_value=exists).start()
                client.upload_dataframe_fast(frame, 'dbo', 't', if_exists='append')
                _, _, statements = native.return_value.write.call_args[0]
                locks = [i for i, s in enumerate(statements) if 'sp_getapplock' in s]
                creates = [i for i, s in enumerate(statements) if 'CREATE TABLE' in s]
                if exists:
                    self.assertEqual((locks, creates), ([], []))
                else:
                    self.assertEqual(len(locks), 1)
                    self.assertIn("@LockOwner = N'Transaction'", statements[locks[0]])
                    self.assertIn("N'mage export dbo.t'", statements[locks[0]])
                    self.assertLess(locks[0], creates[0])
                patch.stopall()

    def test_the_native_client_writes_the_table_in_one_call(self):
        import pandas as pd

        client = self.client()
        native = patch.object(MSSQL, '_MSSQL__native_connection').start()
        self.addCleanup(patch.stopall)
        patch.object(MSSQL, 'table_exists', return_value=True).start()
        frame = pd.DataFrame({'id': [1, 2], 'doc': [{'a': 1}, None]})
        with patch('mage_ai.io.mssql.create_engine') as create_engine:
            client.upload_dataframe_fast(frame, 'dbo', 't', if_exists='replace')
            create_engine.assert_not_called()
        data, table, statements = native.return_value.write.call_args[0]
        self.assertEqual(table, 'dbo.t')
        self.assertIn('DROP TABLE [dbo].[t]', statements)
        self.assertTrue(any(
            s.startswith("IF OBJECT_ID(N'[dbo].[t]', N'U') IS NULL CREATE TABLE dbo.t")
            for s in statements))
        import polars as pl

        written = pl.read_ipc_stream(data)
        self.assertEqual(written['doc'].to_list(), ['{"a": 1}', None])

    def test_upserts_and_the_switch_keep_sqlalchemy(self):
        import os

        import pandas as pd

        client = self.client()
        frame = pd.DataFrame({'id': [1]})
        with patch.object(MSSQL, '_MSSQL__native_connection') as native, \
                patch('mage_ai.io.mssql.create_engine') as create_engine:
            create_engine.side_effect = RuntimeError('sqlalchemy')
            with self.assertRaisesRegex(RuntimeError, 'sqlalchemy'):
                client.upload_dataframe_fast(frame, 'dbo', 't', unique_conflict_method='UPDATE',
                                             unique_constraints=['id'])
            with patch.dict(os.environ, {'MAGE_MSSQL_NATIVE_EXPORTS': 'off'}):
                with self.assertRaisesRegex(RuntimeError, 'sqlalchemy'):
                    client.upload_dataframe_fast(frame, 'dbo', 't')
            native.return_value.write.assert_not_called()

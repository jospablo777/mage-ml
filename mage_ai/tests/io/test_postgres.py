import unittest
from unittest.mock import patch

import numpy as np
import pandas as pd
from psycopg2 import OperationalError
from psycopg2.extensions import TRANSACTION_STATUS_IDLE, TRANSACTION_STATUS_INTRANS

from mage_ai.io.constants import (
    UNIQUE_CONFLICT_METHOD_IGNORE,
    UNIQUE_CONFLICT_METHOD_UPDATE,
)
from mage_ai.io.postgres import INSERT_PAGE_SIZE, Postgres


class PostgresConnectionTest(unittest.TestCase):
    def loader(self, **kwargs):
        return Postgres(
            dbname='test', user='mage', password='password', host='db.internal',
            verbose=False, **kwargs,
        )

    @patch('mage_ai.io.postgres.connect', side_effect=OperationalError('connection failed'))
    def test_connection_failure_propagates(self, connect):
        with self.assertRaisesRegex(OperationalError, 'connection failed'):
            self.loader().open()

    @patch('mage_ai.io.postgres.connect')
    def test_direct_connection_preserves_libpq_port_options(self, connect):
        for port in (None, '5432,5433'):
            with self.subTest(port=port):
                loader = self.loader(port=port)
                loader.open()
                self.assertEqual(connect.call_args.kwargs['port'], port)
                loader.close()

    @patch('mage_ai.shared.ssh.SSHTunnelForwarder')
    @patch('mage_ai.io.postgres.connect')
    def test_tunnel_uses_loopback_and_an_assigned_port(self, connect, forwarder):
        forwarder.return_value.local_bind_port = 15432
        loader = self.loader(connection_method='ssh_tunnel', port='5432', ssh_port='22')

        loader.open()

        self.assertEqual(forwarder.call_args.kwargs['local_bind_address'], ('127.0.0.1', 0))
        self.assertEqual(forwarder.call_args.kwargs['remote_bind_address'], ('db.internal', 5432))
        self.assertEqual(connect.call_args.kwargs['host'], '127.0.0.1')
        self.assertEqual(connect.call_args.kwargs['port'], 15432)
        loader.close()
        forwarder.return_value.stop.assert_called_once()
        connect.return_value.close.assert_called_once()

    @patch('mage_ai.shared.ssh.SSHTunnelForwarder')
    @patch('mage_ai.io.postgres.connect', side_effect=OperationalError('connection failed'))
    def test_connection_failure_stops_tunnel(self, connect, forwarder):
        loader = self.loader(connection_method='ssh_tunnel')

        with self.assertRaises(OperationalError):
            loader.open()

        forwarder.return_value.stop.assert_called_once()
        self.assertIsNone(loader.ssh_tunnel)

    @patch('mage_ai.shared.ssh.SSHTunnelForwarder')
    @patch('mage_ai.io.postgres.connect')
    def test_tunnel_failure_stops_tunnel(self, connect, forwarder):
        forwarder.return_value.start.side_effect = RuntimeError('tunnel failed')
        loader = self.loader(connection_method='ssh_tunnel')

        with self.assertRaisesRegex(RuntimeError, 'tunnel failed'):
            loader.open()

        connect.assert_not_called()
        forwarder.return_value.stop.assert_called_once()
        self.assertIsNone(loader.ssh_tunnel)


class NumpyAdapterTest(unittest.TestCase):
    """
    psycopg2 rejects numpy integers and booleans, and numpy floats reached the float
    adapter through inheritance, where numpy 2's repr produced "np.float64(0.5)".
    """

    def quoted(self, value):
        from psycopg2.extensions import adapt

        return adapt(value).getquoted()

    def test_numpy_integers_bind_as_numbers(self):
        for value in (np.int8(3), np.int16(3), np.int32(3), np.int64(345100), np.uint8(3)):
            with self.subTest(dtype=type(value).__name__):
                self.assertEqual(self.quoted(value), str(int(value)).encode())

    def test_numpy_booleans_bind_as_booleans(self):
        self.assertEqual(self.quoted(np.bool_(True)), b'true')
        self.assertEqual(self.quoted(np.bool_(False)), b'false')

    def test_numpy_floats_bind_as_numbers(self):
        self.assertEqual(self.quoted(np.float64(0.5)), b'0.5')
        self.assertEqual(self.quoted(np.float32(0.5)), b'0.5')

    def test_numpy_nan_uses_the_postgres_literal(self):
        self.assertEqual(self.quoted(np.float64('nan')), b"'NaN'::float")


class FakeCursor:
    def __init__(self, connection):
        self.connection = connection

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False

    def execute(self, query, params=None):
        self.connection.statements.append(query)

    def copy_expert(self, query, buffer):
        self.connection.copy_calls.append((query, buffer.getvalue()))


class FakeInfo:
    def __init__(self, connection):
        self.connection = connection

    @property
    def transaction_status(self):
        # psycopg2 opens a transaction with the first statement after a commit.
        if self.connection.statements[self.connection.committed_through:]:
            return TRANSACTION_STATUS_INTRANS
        return TRANSACTION_STATUS_IDLE


class FakeConnection:
    closed = False

    def close(self):
        self.closed = True

    def __init__(self):
        self.statements = []
        self.copy_calls = []
        self.commits = 0
        self.rollbacks = 0
        self.committed_through = 0
        self.info = FakeInfo(self)

    def cursor(self, *args, **kwargs):
        return FakeCursor(self)

    def commit(self):
        self.commits += 1
        self.committed_through = len(self.statements)

    def rollback(self):
        self.rollbacks += 1


TABLE_TYPES = {
    'case_id': 'bigint',
    'opened_at': 'timestamp with time zone',
    'flag': 'boolean',
    'total_order': 'smallint',
    'note': 'text',
}


class ExportTest(unittest.TestCase):
    """What the exporter hands to psycopg2 for a validated feature batch."""

    def setUp(self):
        self.loader = Postgres(
            dbname='test', user='mage', password='password', host='db.internal', verbose=False,
        )
        self.connection = FakeConnection()
        self.loader._ctx = self.connection
        self.df = pd.DataFrame({
            'case_id': pd.Series([345038, 345039], dtype='int64'),
            'opened_at': pd.to_datetime(['2026-07-20 18:15:34.258586+00:00'] * 2, utc=True),
            'flag': pd.Series([True, False], dtype='bool'),
            'total_order': pd.Series([0, 1], dtype='int16'),
            'note': pd.Series(['first', None]),
        })

    def export(self, **kwargs):
        with patch.object(Postgres, 'table_exists', return_value=True), \
                patch.object(Postgres, '_table_column_types', return_value=TABLE_TYPES):
            self.loader.export(
                self.df,
                schema_name='analytics',
                table_name='daily_orders',
                if_exists='append',
                verbose=False,
                **kwargs,
            )

    def insert(self, **kwargs):
        """Run the insert path with execute_values captured."""
        options = dict(
            unique_constraints=['case_id', 'opened_at'],
            unique_conflict_method=UNIQUE_CONFLICT_METHOD_IGNORE,
        )
        options.update(kwargs)

        with patch('mage_ai.io.postgres.execute_values') as execute:
            self.export(**options)

        return execute.call_args

    def test_rows_go_out_in_pages_rather_than_one_statement_each(self):
        """
        psycopg2's executemany sends one statement per row, so a batch costs one
        network round trip per row. execute_values sends a page of rows in one.
        """
        call = self.insert()

        self.assertIn('VALUES %s', call.args[1])
        self.assertEqual(call.kwargs['page_size'], INSERT_PAGE_SIZE)
        self.assertEqual(len(call.args[2]), 2)

    def test_the_page_size_is_configurable(self):
        self.assertEqual(self.insert(insert_page_size=25).kwargs['page_size'], 25)

    def test_conflict_clause_uses_the_unique_constraint(self):
        query = self.insert().args[1]

        self.assertIn('ON CONFLICT ("case_id", "opened_at")', query)
        self.assertIn('DO NOTHING', query)

    def test_conflict_update_assigns_every_column(self):
        query = self.insert(unique_conflict_method=UNIQUE_CONFLICT_METHOD_UPDATE).args[1]

        self.assertIn('DO UPDATE SET', query)
        self.assertIn('"note" = EXCLUDED."note"', query)

    def test_each_value_is_cast_to_its_column_type(self):
        template = self.insert().kwargs['template']

        self.assertEqual(
            template,
            '(%s::bigint, %s::timestamp with time zone, %s::boolean, %s::smallint, %s::text)',
        )

    def test_every_bound_value_is_adaptable(self):
        from psycopg2.extensions import adapt

        for row in self.insert().args[2]:
            for value in row:
                if value is None:
                    continue
                adapt(value).getquoted()

    def test_missing_values_become_null(self):
        self.assertIsNone(self.insert().args[2][1][-1])

    def test_copy_path_writes_microsecond_timestamps(self):
        with patch.dict('os.environ', MAGE_POSTGRES_BINARY_COPY='off'):
            self.export()

        query, contents = self.connection.copy_calls[0]
        self.assertIn('COPY analytics.daily_orders', query)
        self.assertEqual(
            contents.splitlines()[1],
            '345039\t2026-07-20 18:15:34.258586+00:00\tfalse\t1\t\\N',
        )
        self.assertEqual(self.connection.commits, 1)

    def test_copy_path_sends_binary_rows_when_the_columns_encode_to_the_table(self):
        from mage_ai.io import postgres_native

        if not postgres_native.enabled():
            self.skipTest('column_atlas_native has no binary COPY')
        self.export()

        query, contents = self.connection.copy_calls[0]
        self.assertIn('FROM STDIN (FORMAT binary)', query)
        self.assertTrue(contents.startswith(b'PGCOPY\n\xff\r\n\x00'))
        self.assertEqual(self.connection.commits, 1)

    def test_a_failed_export_rolls_back(self):
        with patch('mage_ai.io.postgres.execute_values', side_effect=RuntimeError('boom')):
            with self.assertRaises(RuntimeError):
                self.export(
                    unique_constraints=['case_id'],
                    unique_conflict_method=UNIQUE_CONFLICT_METHOD_IGNORE,
                )

        self.assertEqual(self.connection.rollbacks, 1)
        self.assertEqual(self.connection.commits, 0)


class ContextTest(unittest.TestCase):
    """What ending a with block does with statements execute() ran."""

    def loader(self):
        loader = Postgres(dbname='test', user='mage', password='p', host='db', verbose=False)
        connection = FakeConnection()
        loader.open = lambda: setattr(loader, '_ctx', connection)
        return loader, connection

    def test_statements_are_committed_when_the_block_ends(self):
        """execute() alone in a with block was rolled back by close, without a word."""
        loader, connection = self.loader()

        with loader as postgres:
            postgres.execute('DELETE FROM orders')

        self.assertEqual(connection.commits, 1, 'the DELETE must be committed')
        self.assertTrue(connection.closed)

    def test_statements_are_not_committed_after_an_error(self):
        loader, connection = self.loader()

        with self.assertRaises(ValueError):
            with loader as postgres:
                postgres.execute('DELETE FROM orders')
                raise ValueError('the block failed')

        self.assertEqual(connection.commits, 0, 'a failed block must commit nothing')
        self.assertTrue(connection.closed)

    def test_a_commit_that_fails_still_closes(self):
        loader, connection = self.loader()

        def refuse():
            raise RuntimeError('deferred constraint violated')

        connection.commit = refuse
        with self.assertRaisesRegex(RuntimeError, 'deferred constraint'):
            with loader as postgres:
                postgres.execute('INSERT INTO child VALUES (1, 999)')

        self.assertTrue(connection.closed, 'the connection must be closed')
        self.assertNotIn('_ctx', loader.__dict__)

    def test_nothing_to_commit_commits_nothing(self):
        loader, connection = self.loader()

        with loader:
            pass

        self.assertEqual(connection.commits, 0, 'an idle connection needs no commit')


class DefaultLoadZoneTest(unittest.TestCase):
    """
    read_sql builds timestamptz columns from psycopg2's values, which carry the server's
    TimeZone offset: on a server in a zone with daylight saving time, rows on both sides of
    a change made an object column (.dt failed), and other days a column in a fixed offset.
    """

    def setUp(self):
        import datetime as dt

        self.loader = Postgres(
            dbname='test', user='mage', password='password', host='db.internal', verbose=False,
        )
        self.loader._ctx = FakeConnection()
        est = dt.timezone(dt.timedelta(hours=-5))
        edt = dt.timezone(dt.timedelta(hours=-4))
        self.mixed = pd.DataFrame({
            'id': [1, 2, 3],
            'at': pd.Series([dt.datetime(2026, 3, 8, 1, 59, 59, tzinfo=est),
                             dt.datetime(2026, 3, 8, 3, 0, 0, tzinfo=edt), None], dtype=object),
            'fixed': pd.to_datetime(
                ['2026-01-05 07:00', '2026-01-06 07:00', None]).tz_localize(est),
            'naive': pd.to_datetime(['2026-01-05 07:00', None, '2026-01-06 07:00']),
            'note': ['a', None, 'c'],
        })

    def load(self, frame):
        with patch('mage_ai.io.sql.BaseSQL.load', return_value=frame), \
                patch.object(Postgres, '_transaction_idle', return_value=False):
            return self.loader.load('SELECT 1', verbose=False)

    def test_zoned_timestamps_are_in_utc(self):
        frame = self.load(self.mixed)

        self.assertEqual(str(frame['at'].dtype), 'datetime64[us, UTC]')
        self.assertEqual(frame['at'].dt.hour.tolist()[:2], [6, 7])
        self.assertTrue(pd.isna(frame['at'][2]))
        self.assertEqual(str(frame['fixed'].dtype), 'datetime64[us, UTC]')
        self.assertEqual(frame['fixed'][0], pd.Timestamp('2026-01-05 12:00', tz='UTC'))
        self.assertEqual(str(frame['naive'].dtype), 'datetime64[us]')
        self.assertEqual(frame['note'][0], 'a')
        self.assertTrue(pd.isna(frame['note'][1]))

    def test_text_and_chunks_are_left_alone(self):
        text = pd.DataFrame({'at': ['2026-03-08 01:59:59-05', None]})
        loaded = self.load(text)['at']
        self.assertEqual(loaded[0], '2026-03-08 01:59:59-05')
        self.assertTrue(pd.isna(loaded[1]))
        chunks = iter([self.mixed])
        self.assertIs(self.load(chunks), chunks)


class TableCreationLockTest(unittest.TestCase):
    """L-217: exports that find no table wait for the one that creates it."""

    def setUp(self):
        self.loader = Postgres(
            dbname='test', user='mage', password='password', host='db.internal', verbose=False,
        )
        self.connection = FakeConnection()
        self.loader._ctx = self.connection

    def test_an_existing_table_takes_no_lock(self):
        with patch.object(Postgres, 'table_exists', return_value=True), \
                patch.object(Postgres, '_table_column_types', return_value=TABLE_TYPES):
            self.loader.export(
                pd.DataFrame({'case_id': [1]}), schema_name='analytics', table_name='t',
                if_exists='append', verbose=False,
            )
        self.assertFalse(any('pg_advisory' in s for s in self.connection.statements))

    def test_one_table_has_one_lock_key_however_named(self):
        keys = []
        with patch.object(FakeCursor, 'execute', lambda cursor, query, params=None:
                          keys.append(params[0]) if params else None):
            cursor = self.connection.cursor()
            self.assertTrue(self.loader._lock_creation(cursor, 'Analytics', 'Daily'))
            self.assertTrue(self.loader._lock_creation(cursor, 'analytics', 'daily'))
            self.loader._lock_creation(cursor, 'analytics', 'other')
        self.assertEqual(keys[0], keys[1])
        self.assertNotEqual(keys[0], keys[2])
        self.assertTrue(-2**63 <= keys[0] < 2**63)

    def test_a_server_without_advisory_locks_goes_on_without_one(self):
        from psycopg2 import errors

        statements = []

        def execute(cursor, query, params=None):
            statements.append(query)
            if 'pg_advisory' in query:
                raise errors.UndefinedFunction('function pg_advisory_xact_lock does not exist')

        with patch.object(FakeCursor, 'execute', execute):
            locked = self.loader._lock_creation(self.connection.cursor(), 'analytics', 't')
        self.assertFalse(locked)
        self.assertEqual(statements[-1], 'ROLLBACK TO SAVEPOINT mage_table_creation')

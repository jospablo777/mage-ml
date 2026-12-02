import unittest

from mage_integrations.destinations.mysql import MySQL
from mage_integrations.destinations.mysql.utils import convert_column_to_type
from mage_integrations.tests.destinations.sql.mixins import SQLDestinationMixin

SCHEMA = {
    'properties': {
        'ID': {
            'type': ['null', 'string'],
        },
    },
    'type': 'object',
}
SCHEMA_NAME = 'test'
STREAM = 'mysqltest'
TABLE_NAME = 'test_table'
DATABASE_NAME = 'test_db'


class MySQLDestinationTests(unittest.TestCase, SQLDestinationMixin):
    config = {
        'database': 'database',
        'host': 'host',
        'password': 'password',
        'username': 'username',
        'lower_case': False,
    }
    conn_class_path = 'mage_integrations.destinations.mysql.MySQLConnection'
    destination_class = MySQL
    expected_conn_class_kwargs = dict(
        database='database',
        host='host',
        password='password',
        port=None,
        username='username',
        connection_method='direct',
        conn_kwargs=None,
        ssh_host=None,
        ssh_port=22,
        ssh_username=None,
        ssh_password=None,
        ssh_pkey=None,
    )
    expected_template_config = {
        'config': {
          'database': '',
          'host': '',
          'password': '',
          'port': 3306,
          'table': '',
          'username': '',
          'lower_case': True
        },
    }

    def test_create_table_commands(self):
        destination = MySQL(config=self.config)
        destination.key_properties = {}
        table_commands = destination.build_create_table_commands(SCHEMA,
                                                                 SCHEMA_NAME,
                                                                 STREAM,
                                                                 TABLE_NAME,
                                                                 DATABASE_NAME)
        self.assertEqual(
            table_commands,
            # CHAR(255) cut text at 255 characters and dropped trailing spaces.
            ['CREATE TABLE test_db.test_table (ID LONGTEXT)']
        )

    def test_create_table_column_types(self):
        destination = MySQL(config=self.config)
        destination.key_properties = {STREAM: ['id']}
        schema = {
            'properties': {
                'id': {'type': ['string']},
                'flag': {'type': ['null', 'boolean']},
                'count': {'type': ['null', 'integer']},
                'unsigned_count': {'type': ['null', 'integer'], 'minimum': 0},
                'price': {'type': ['null', 'number']},
                'payload': {'type': ['null', 'object']},
                'tags': {'type': ['null', 'array'], 'items': {'type': ['null', 'string']}},
                'created': {'type': ['null', 'string'], 'format': 'date-time'},
            },
            'type': 'object',
        }

        table_commands = destination.build_create_table_commands(
            schema, SCHEMA_NAME, STREAM, TABLE_NAME, DATABASE_NAME,
        )

        self.assertEqual(table_commands, [
            'CREATE TABLE test_db.test_table (id VARCHAR(255) NOT NULL, flag BOOLEAN, '
            '_count BIGINT, unsigned_count BIGINT UNSIGNED, price DOUBLE, payload JSON, '
            'tags LONGTEXT, created DATETIME(6), PRIMARY KEY (id))'
        ])

    def test_integers_are_written_as_numbers(self):
        # CAST to UNSIGNED wrapped negative values around; values above 2**63 must stay.
        self.assertEqual(convert_column_to_type('-5', 'SIGNED'), '-5')
        self.assertEqual(convert_column_to_type(str(2**64 - 1), 'SIGNED'), str(2**64 - 1))
        self.assertEqual(convert_column_to_type('True', 'SIGNED'), '1')
        self.assertEqual(convert_column_to_type('False', 'SIGNED'), '0')

    def test_columns_that_take_null(self):
        from mage_integrations.destinations.mysql.utils import is_nullable

        self.assertTrue(is_nullable({'type': ['null', 'string']}))
        self.assertTrue(is_nullable({'type': 'null'}))
        self.assertTrue(is_nullable({'anyOf': [{'type': 'string'}, {'type': 'null'}]}))
        self.assertTrue(is_nullable({'anyOf': [{'type': ['null', 'integer']}]}))
        self.assertFalse(is_nullable({'type': 'string'}))
        self.assertFalse(is_nullable({'anyOf': [{'type': 'string'}]}))
        self.assertFalse(is_nullable({}))

    def test_arrays_keep_their_backslashes(self):
        from mage_integrations.destinations.mysql.utils import convert_array

        self.assertEqual(convert_array(['a', "it's", None, 'back\\slash', {'k': [1]}], {}),
                         "'{a, it''s, None, back\\\\slash, {''k'': [1]}}'")

    def test_utc_date_times_written_with_z(self):
        self.assertEqual(convert_column_to_type('2026-01-02T03:04:05.5Z', 'DATETIME(6)'),
                         "CAST('2026-01-02T03:04:05.5+00:00' AS DATETIME(6))")
        self.assertEqual(convert_column_to_type('Z', 'DATETIME(6)'), "CAST('Z' AS DATETIME(6))")
        self.assertEqual(convert_column_to_type('xyZ', 'CHAR'), "CAST('xyZ' AS CHAR)")


class LowerCaseSettingTests(unittest.TestCase):
    def test_lower_case_and_the_old_template_key_both_apply(self):
        base = {'database': 'db', 'host': 'h', 'password': 'p', 'port': 3306,
                'table': 't', 'username': 'u'}
        self.assertTrue(MySQL(config=base).use_lowercase)
        self.assertFalse(MySQL(config={**base, 'lower_case': False}).use_lowercase)
        # Configs made from the old template hold use_lowercase.
        self.assertFalse(MySQL(config={**base, 'use_lowercase': False}).use_lowercase)
        self.assertTrue(
            MySQL(config={**base, 'lower_case': True, 'use_lowercase': False}).use_lowercase,
        )

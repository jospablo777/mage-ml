"""
The `options` of a PostgreSQL metadata database URL reach its connections, and its schema is
found in either way libpq takes it. The engine's own options (`-c timezone=utc`) replaced the
URL's, so `-c statement_timeout=5000` in the URL read 0 on the connection; and a schema
written `-csearch_path=mage`, the way SQLAlchemy's docs write it, was not found: the schema
was never made, and with a role that may not write to `public` (PostgreSQL 15 and later) no
migration ran, "no schema has been selected to create in" (Linux campaign).
"""
import unittest

from mage_ai.orchestration.db import connect_args_for, get_postgresql_schema

BASE = 'postgresql+psycopg2://mage:secret@db:5432/mage'


class PostgresUrlOptionsTest(unittest.TestCase):
    def test_the_url_s_options_come_first_and_utc_last(self):
        found = connect_args_for(f'{BASE}?options=-c%20statement_timeout%3D5000')
        self.assertEqual(found['options'], '-c statement_timeout=5000 -c timezone=utc')
        self.assertEqual(connect_args_for(BASE)['options'], '-c timezone=utc')

    def test_doubled_percent_signs_read_as_one(self):
        # The form docs/production/configuring-production-settings shows.
        found = connect_args_for(f'{BASE}?options=-c%%20search_path%%3Dmage')
        self.assertEqual(found['options'], '-c search_path=mage -c timezone=utc')

    def test_the_schema_in_each_form(self):
        for options in ('-c%20search_path%3Dmage', '-csearch_path%3Dmage',
                        '-c%%20search_path%%3Dmage', '--search_path%3Dmage',
                        '-c%20statement_timeout%3D5000%20-c%20search_path%3Dmage'):
            with self.subTest(options=options):
                self.assertEqual(get_postgresql_schema(f'{BASE}?options={options}'), 'mage')
        self.assertEqual(get_postgresql_schema(
            'postgresql://mage@db/mage?options=-csearch_path%3Dmage'), 'mage')
        self.assertIsNone(get_postgresql_schema(BASE))
        self.assertIsNone(get_postgresql_schema('sqlite:///mage-ai.db'))

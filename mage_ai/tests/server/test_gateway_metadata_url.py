"""
The metadata database URL the gateway gets carries the options as MageML reads them, in a form
the gateway's URL parser reads. SQLAlchemy rendered a space in them as "+", which the gateway
does not read as a space, so the documented "-c%20search_path%3Dmage" reached PostgreSQL as
"-c+search_path=mage"; the doubled form of configuring-production-settings as
"-c% search_path%=mage". Every gateway connection failed ("unrecognized configuration
parameter"), and its shadow reads and served routes fell back to the server (Linux campaign).
"""
import unittest
from unittest import mock

from sqlalchemy.engine import make_url

from mage_ai.server import gateway

BASE = 'postgresql+psycopg2://mage:secret@db:5432/mage'


class MetadataUrlTest(unittest.TestCase):
    def url_for(self, url):
        engine = mock.Mock(url=make_url(url))
        with mock.patch('mage_ai.orchestration.db.engine', engine), \
                mock.patch('mage_ai.orchestration.db.db_connection_url', url):
            return gateway.metadata_url()

    def test_a_space_in_the_options_is_percent_encoded(self):
        for options in ('-c%20search_path%3Dmage', '-c%%20search_path%%3Dmage'):
            with self.subTest(options=options):
                raw = self.url_for(f'{BASE}?options={options}')
                self.assertIn('options=-c%20search_path%3Dmage', raw)
                self.assertNotIn('+', raw)

    def test_doubled_percent_signs_read_as_one(self):
        found = make_url(self.url_for(f'{BASE}?options=-c%%20search_path%%3Dmage&sslmode=require'))
        self.assertEqual(found.query['options'], '-c search_path=mage')
        self.assertEqual(found.query['sslmode'], 'require')
        self.assertEqual(found.drivername, 'postgresql')
        self.assertEqual(found.password, 'secret')

    def test_other_urls_keep_their_options(self):
        found = make_url(self.url_for(f'{BASE}?options=-csearch_path%3Dmage'))
        self.assertEqual(found.query['options'], '-csearch_path=mage')
        self.assertNotIn('options', make_url(self.url_for(BASE)).query)

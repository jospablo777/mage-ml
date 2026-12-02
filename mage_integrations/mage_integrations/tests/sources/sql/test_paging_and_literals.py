"""
SQL sources page within their batch and write bookmark and filter values as literals that
PostgreSQL reads whole: I-651 (pages read past _limit), I-652 (timestamptz bookmarks lost
their offset), I-653 (a quote ended the literal).
"""
import unittest
from unittest.mock import patch

from mage_integrations.sources.catalog import Catalog
from mage_integrations.sources.postgresql import PostgreSQL

PROPERTIES = {
    'id': {'type': ['integer']},
    'name': {'type': ['null', 'string']},
    'updated_at': {'type': ['null', 'string'], 'format': 'date-time'},
}


def source(query, state=None, **config):
    metadata = [dict(breadcrumb=[], metadata=dict(selected=True))] + [
        dict(breadcrumb=['properties', c], metadata=dict(selected=True)) for c in PROPERTIES
    ]
    catalog = Catalog.from_dict(dict(streams=[dict(
        tap_stream_id='t', stream='t', schema=dict(properties=PROPERTIES), metadata=metadata,
        replication_method='INCREMENTAL', replication_key='updated_at', key_properties=['id'],
    )]))
    return PostgreSQL(
        catalog=catalog, query=query, state=state, verbose=0,
        config=dict(database='d', host='h', password='p', username='u', schema='s', **config),
    )


class Pages:
    """A connection that answers each page with as many rows as there are left."""

    def __init__(self, total):
        self.total = total
        self.queries = []

    def load(self, sql):
        self.queries.append(sql)
        limit, offset = sql.rsplit('LIMIT ', 1)[1].split(' OFFSET ')
        count = max(0, min(int(limit), self.total - int(offset)))
        return [(i, 'n', None) for i in range(count)]


def read(src, pages):
    stream = src.catalog.streams[0]
    with patch.object(src, 'build_connection', return_value=pages), \
            patch('mage_integrations.sources.sql.base.sleep'):
        return [len(rows) for rows in src.load_data(stream, bookmarks=None, query=src.query)]


def limits(pages):
    return [q.rsplit('LIMIT ', 1)[1] for q in pages.queries]


class PagingTest(unittest.TestCase):
    def test_a_batch_reads_its_own_rows_with_a_larger_page(self):
        pages = Pages(10_000)
        sizes = read(source({'_offset': 100, '_limit': 50}), pages)
        self.assertEqual(sizes, [50])
        self.assertEqual(limits(pages), ['50 OFFSET 100'])

    def test_a_batch_reads_its_own_rows_with_smaller_pages(self):
        pages = Pages(10_000)
        sizes = read(source({'_offset': 0, '_limit': 100}, subbatch_fetch_limit=30), pages)
        self.assertEqual(sizes, [30, 30, 30, 10])
        self.assertEqual(limits(pages), ['30 OFFSET 0', '30 OFFSET 30', '30 OFFSET 60',
                                         '10 OFFSET 90'])

    def test_the_last_batch_stops_at_the_end_of_the_table(self):
        pages = Pages(120)
        sizes = read(source({'_offset': 100, '_limit': 50}), pages)
        self.assertEqual(sizes, [20])


class LiteralsTest(unittest.TestCase):
    def test_quotes_and_timestamptz_bookmarks_reach_postgresql_whole(self):
        pages = Pages(0)
        src = source({'name': "o'brien"})
        stream = src.catalog.streams[0]
        with patch.object(src, 'build_connection', return_value=pages):
            list(src.load_data(stream, query=src.query,
                               bookmarks={'updated_at': '2026-01-02T03:04:05+05:30'}))
        sql = pages.queries[0]
        self.assertIn(""""name" = CAST('o''brien' AS VARCHAR)""", sql)
        # An untyped literal: PostgreSQL reads it as the column's type, offset included.
        self.assertIn(""""updated_at" >= '2026-01-02T03:04:05+05:30'""", sql)

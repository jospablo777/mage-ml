import json
import unittest

from mage_ai.streaming import sql


class StreamSqlTest(unittest.TestCase):
    """The editor runs a stream's SQL block as the engine does (stream_sql.rs's tests)."""

    def test_a_query_filters_and_computes_over_the_batch(self):
        messages = [
            dict(card='a', amount=50, country='cr'),
            dict(card='b', amount=150, country='us'),
            dict(card='c', amount=250.5),
        ]
        self.assertEqual(
            sql.run(
                'SELECT card, amount * 2 AS doubled, upper(country) AS country FROM messages '
                'WHERE amount > 100 ORDER BY card',
                messages,
            ),
            [
                dict(card='b', doubled=300.0, country='US'),
                dict(card='c', doubled=501.0, country=None),
            ],
        )

    def test_broadcast_values_are_a_table_and_aggregates_work(self):
        messages = [dict(card='a', amount=50), dict(card='a', amount=150),
                    dict(card='b', amount=120)]
        self.assertEqual(
            sql.run(
                'SELECT card, count(*) AS high FROM {{ df_1 }} CROSS JOIN broadcast '
                'WHERE amount > threshold GROUP BY card ORDER BY card;',
                messages,
                dict(threshold=100),
            ),
            [dict(card='a', high=1), dict(card='b', high=1)],
        )

    def test_references_and_messages_that_are_not_objects_are_explained(self):
        self.assertEqual(sql.query_of('SELECT * FROM {{ df_1 }};\n'), 'SELECT * FROM messages')
        with self.assertRaisesRegex(sql.StreamSqlError, 'df_2'):
            sql.query_of('SELECT * FROM {{ df_2 }}')
        with self.assertRaisesRegex(sql.StreamSqlError, 'no query'):
            sql.query_of('  ;  ')
        with self.assertRaisesRegex(sql.StreamSqlError, 'JSON objects'):
            sql.run('SELECT * FROM messages', [dict(a=1), [1, 2]])
        self.assertEqual(sql.run('SELECT * FROM messages', []), [])

    def test_a_comparison_with_a_subquery_is_refused_as_services_refuse_it(self):
        # Python's Polars runs it; the engine's (the Rust crate) does not.
        with self.assertRaisesRegex(sql.StreamSqlError, 'CROSS JOIN broadcast'):
            sql.run('SELECT * FROM messages WHERE amount > (SELECT threshold FROM broadcast)',
                    [dict(amount=1)], dict(threshold=0))
        # A subquery as a table is fine.
        self.assertEqual(
            sql.run('SELECT * FROM (SELECT amount FROM messages) WHERE amount > 0',
                    [dict(amount=1)]),
            [dict(amount=1)],
        )

    def test_columns_keep_field_order_and_types_follow_the_values(self):
        # The same case and text as stream_sql.rs's test of the same name.
        messages = [
            json.loads('{"id": 1, "ok": true, "score": 1.5, "tags": ["a"], "mixed": 1}'),
            json.loads('{"id": 2, "ok": null, "score": 2, "user": {"b": 1, "a": "x"}, '
                       '"mixed": "two", "big": 18446744073709551615}'),
        ]
        rows = sql.run('SELECT * FROM messages', messages)
        self.assertEqual(
            [json.dumps(row, separators=(',', ':'), ensure_ascii=False) for row in rows],
            [
                '{"id":1,"ok":true,"score":1.5,"tags":"[\\"a\\"]","mixed":"1","user":null,'
                '"big":null}',
                '{"id":2,"ok":null,"score":2.0,"tags":null,"mixed":"two",'
                '"user":"{\\"a\\":\\"x\\",\\"b\\":1}","big":1.8446744073709552e+19}',
            ],
        )


class DeclaredColumnsTest(unittest.TestCase):
    def test_declared_columns_are_there_of_their_type_whatever_the_batch_holds(self):
        # The same case and text as stream_sql.rs's test of the same name.
        rows = sql.run(
            'SELECT card, amount, flag, n FROM messages',
            [dict(card=7, amount=3, n=2.5), dict(card='b', amount='x')],
            columns=dict(amount='float', card='text', flag='boolean', n='integer'),
        )
        self.assertEqual(
            [json.dumps(row, separators=(',', ':')) for row in rows],
            ['{"card":"7","amount":3.0,"flag":null,"n":null}',
             '{"card":"b","amount":null,"flag":null,"n":null}'],
        )
        with self.assertRaisesRegex(sql.StreamSqlError, 'integer, float'):
            sql.columns_of(dict(columns=dict(a='number')))


class WindowedSqlTest(unittest.TestCase):
    """A query grouped by a window of event time is a window block (export._window_spec)."""

    def test_tumbling_hopping_and_session_windows_with_their_aggregates(self):
        self.assertEqual(
            sql.window_of(
                'SELECT card_id, window_start, count(*) AS payments, sum(amount) AS total, '
                'min(amount) AS smallest, max(amount) AS largest, avg(amount) AS mean, '
                'count(DISTINCT shop_id) AS shops FROM {{ df_1 }} '
                "GROUP BY card_id, HOP(INTERVAL '1 minute', INTERVAL '10 seconds')"
            ),
            dict(key='card_id', key_as='card_id', type='hopping', size_seconds=60.0,
                 slide_seconds=10.0, aggregate=dict(
                     payments='count', total=dict(sum='amount'), smallest=dict(min='amount'),
                     largest=dict(max='amount'), mean=dict(avg='amount'),
                     shops=dict(distinct='shop_id'))),
        )
        self.assertEqual(
            sql.window_of("SELECT user.id AS uid, max(x) AS m FROM messages "
                          "GROUP BY user.id, session(INTERVAL '5 minutes')"),
            dict(key='user.id', key_as='uid', type='session', gap_seconds=300.0,
                 aggregate=dict(m=dict(max='x'))),
        )
        self.assertEqual(
            sql.window_of("SELECT count(*) AS n FROM messages GROUP BY TUMBLE(INTERVAL '2 hours')"),
            dict(key=None, type='tumbling', size_seconds=7200.0, aggregate=dict(n='count')),
        )
        # Without a window, a query is not one.
        self.assertIsNone(sql.window_of('SELECT a, count(*) AS n FROM messages GROUP BY a'))

    def test_what_a_window_cannot_do_is_explained(self):
        for query, message in (
            ("SELECT count(*) AS n FROM messages WHERE x > 1 GROUP BY TUMBLE(INTERVAL '1 minute')",
             'no WHERE'),
            ("SELECT count(*) FROM messages GROUP BY TUMBLE(INTERVAL '1 minute')", 'with AS'),
            ('SELECT count(*) AS n FROM messages GROUP BY TUMBLE(5)', 'not a window length'),
            ("SELECT a, count(*) AS n FROM messages GROUP BY TUMBLE(INTERVAL '1 minute')",
             'neither the window'),
            ("SELECT a, b, count(*) AS n FROM messages GROUP BY a, b, "
             "TUMBLE(INTERVAL '1 minute')", 'at most one field'),
            ("SELECT median(a) AS m FROM messages GROUP BY TUMBLE(INTERVAL '1 minute')",
             'not a window aggregate'),
            ("SELECT count(*) AS n FROM messages GROUP BY TUMBLE(INTERVAL '1 minute'",
             'does not parse'),
        ):
            with self.subTest(query=query):
                with self.assertRaisesRegex(sql.StreamSqlError, message):
                    sql.window_of(query)
        # The editor's own streaming does not run windows; it says where they run.
        with self.assertRaisesRegex(sql.StreamSqlError, 'Run tab'):
            sql.run("SELECT count(*) AS n FROM messages GROUP BY TUMBLE(INTERVAL '1 minute')",
                    [dict(a=1)])


class PatternSqlTest(unittest.TestCase):
    """A MATCH_RECOGNIZE query is the engine's pattern block (pattern_of)."""

    QUERY = """
        SELECT * FROM {{ df_1 }} MATCH_RECOGNIZE (
          PARTITION BY card_id
          ORDER BY created_at
          MEASURES FIRST(S.amount) AS first_small, L.amount AS large_amount,
                   FINAL SUM(S.amount) AS smalls_total, COUNT(S.*) AS smalls,
                   COUNT(S.shop) AS with_shop, MATCH_ROWTIME() AS matched_at
          ONE ROW PER MATCH
          AFTER MATCH SKIP PAST LAST ROW
          PATTERN (S{3} L) WITHIN INTERVAL '10' MINUTE
          DEFINE S AS S.amount < 1 AND 0 < amount AND user.id IS NOT NULL AND note IS NULL,
                 L AS amount >= 500 AND currency IN ('EUR', 'USD') AND refund = FALSE
                    AND delta <> -2.5
        );
    """

    def test_steps_definitions_and_measures_become_a_pattern(self):
        self.assertEqual(sql.pattern_of(self.QUERY), dict(
            order_by='created_at',
            pattern=dict(
                key='card_id', key_as='card_id', within_seconds=600.0,
                steps=[
                    dict(name='S', times=3, where={
                        'amount': dict(lt=1, gt=0), 'user.id': dict(exists=True),
                        'note': dict(exists=False),
                    }),
                    dict(name='L', where=dict(
                        amount=dict(ge=500), currency={'in': ['EUR', 'USD']},
                        refund=dict(eq=False), delta=dict(ne=-2.5),
                    )),
                ],
                measures=dict(
                    first_small=dict(first='S.amount'), large_amount=dict(last='L.amount'),
                    smalls_total=dict(sum='S.amount'), smalls=dict(count='S'),
                    with_shop=dict(count='S.shop'), matched_at='pattern_end',
                ),
            ),
        ))

    def test_one_or_more_takes_every_further_event_until_the_next_variable(self):
        steps = sql.pattern_of(
            "SELECT * FROM messages MATCH_RECOGNIZE (PARTITION BY k ORDER BY t "
            "MEASURES COUNT(S.*) AS n, L.x AS l PATTERN (S+ M{2,} L) "
            "WITHIN INTERVAL '1' MINUTE DEFINE S AS x < 1, M AS x < 5, L AS x > 9)"
        )['pattern']['steps']
        self.assertEqual(
            [(s['name'], s.get('times', 1), s.get('more', False)) for s in steps],
            [('S', 1, True), ('M', 2, True), ('L', 1, False)],
        )

    def test_optional_variables_take_at_most_one_or_any_number(self):
        steps = sql.pattern_of(
            "SELECT * FROM messages MATCH_RECOGNIZE (PARTITION BY k ORDER BY t "
            "MEASURES L.x AS l PATTERN (A? B* C{0,1} D{0,} E{2,4} F{2,2} L) "
            "WITHIN INTERVAL '1' MINUTE)"
        )['pattern']['steps']
        self.assertEqual(
            [(s['name'], s.get('times', 1), s.get('more', False), s.get('at_most'))
             for s in steps],
            [('A', 0, False, None), ('B', 0, True, None), ('C', 0, False, None),
             ('D', 0, True, None), ('E', 2, False, 4), ('F', 2, False, None),
             ('L', 1, False, None)],
        )

    def test_without_partition_or_definitions_every_event_meets_a_step(self):
        self.assertEqual(
            sql.pattern_of("SELECT a FROM messages MATCH_RECOGNIZE (ORDER BY t "
                           "MEASURES A.x AS a, B.x AS b PATTERN (A B) "
                           "WITHIN INTERVAL '30 seconds')"),
            dict(order_by='t', pattern=dict(
                within_seconds=30.0, steps=[dict(name='A'), dict(name='B')],
                measures=dict(a=dict(last='A.x')),
            )),
        )
        self.assertIsNone(sql.pattern_of('SELECT * FROM messages'))

    def test_what_a_pattern_cannot_do_is_explained(self):
        def query(pattern='(A B)', define='A AS x > 1', measures='B.x AS b',
                  within=" WITHIN INTERVAL '1' MINUTE", rest='', select='*'):
            return (f'SELECT {select} FROM messages MATCH_RECOGNIZE (PARTITION BY k '
                    f'ORDER BY t MEASURES {measures} {rest} PATTERN {pattern}{within} '
                    f'DEFINE {define})')

        for text, message in (
            (query(within=''), 'WITHIN'),
            (query(pattern='(A{3,2} B)'), 'at most fewer than at least'),
            (query(pattern='(A B{1,3})'), 'B is the last variable'),
            (query(pattern='(A{0} B)'), 'A{0} takes no event'),
            (query(pattern='(A B | C)'), 'alternatives and groups are not'),
            (query(pattern='(A B+)'), 'B is the last variable: an optional one'),
            (query(pattern='(A B?)'), 'B is the last variable: an optional one'),
            (query(pattern='(A B A)'), 'A comes twice'),
            (query(define='A AS x > 1 OR y = 2'), 'not a test the engine runs'),
            (query(define='A AS x > B.x'), 'not a test the engine runs'),
            (query(define='A AS B.x > 1'), "another variable's row"),
            (query(define='A AS x = NULL'), 'IS NULL'),
            (query(define='A AS x NOT IN (1, 2)'), 'not a test the engine runs'),
            (query(define='C AS x > 1'), 'C is defined and not in the pattern'),
            (query(measures='B.x'), 'does not parse'),
            (query(measures='x AS b'), 'not a measure'),
            (query(measures='COUNT(*) AS n'), 'not a measure'),
            (query(measures='MEDIAN(B.x) AS m'), 'not a measure'),
            (query(rest='ALL ROWS PER MATCH'), 'ONE ROW PER MATCH'),
            (query(rest='AFTER MATCH SKIP TO NEXT ROW'), 'SKIP PAST LAST ROW'),
            (query(select='b'), 'select k'),
            (query(select='k, c'), 'not a column of the matches'),
            ('SELECT * FROM messages MATCH_RECOGNIZE (ORDER BY t DESC MEASURES A.x AS a '
             "PATTERN (A) WITHIN INTERVAL '1' MINUTE)", 'ascending'),
            ('SELECT * FROM messages MATCH_RECOGNIZE (PARTITION BY a, b ORDER BY t '
             "MEASURES A.x AS a PATTERN (A) WITHIN INTERVAL '1' MINUTE)", 'at most one'),
            ('SELECT * FROM broadcast MATCH_RECOGNIZE (ORDER BY t MEASURES A.x AS a '
             "PATTERN (A) WITHIN INTERVAL '1' MINUTE)", 'reads messages'),
        ):
            with self.subTest(text=text):
                with self.assertRaisesRegex(sql.StreamSqlError, message):
                    sql.pattern_of(text)
        # The editor's own streaming does not run patterns; it says where they run.
        with self.assertRaisesRegex(sql.StreamSqlError, 'Run tab'):
            sql.run(query(), [dict(k=1)])


class TemporalJoinSqlTest(unittest.TestCase):
    QUERY = """
        SELECT o.order_id, p.price, p.name AS product
        FROM {{ df_1 }} AS o
        LEFT JOIN shop.products_history FOR SYSTEM_TIME AS OF o.ordered_at AS p
          ON o.product_id = p.id
        WHERE o.amount > 1
    """

    def test_a_temporal_join_reads_a_table_the_engine_makes_from_the_history(self):
        temporal = sql.temporal_of(self.QUERY)
        self.assertEqual(
            ' '.join(temporal['query'].split()),
            'SELECT o.order_id, p.price, p.name AS product FROM messages AS o '
            'LEFT JOIN __mage_join_0 AS p ON o.__mage_row = p.__mage_row WHERE o.amount > 1',
        )
        self.assertEqual(temporal['joins'], [dict(
            name='__mage_join_0', history='shop.products_history', key='product_id',
            match='id', as_of='ordered_at',
        )])
        self.assertIsNone(sql.temporal_of('SELECT * FROM messages'))

    def test_proctime_quoted_names_and_several_joins(self):
        temporal = sql.temporal_of(
            'SELECT * FROM messages JOIN "Products" FOR SYSTEM_TIME AS OF PROCTIME() '
            'ON "Products".id = product_id '
            'LEFT OUTER JOIN stores FOR SYSTEM_TIME AS OF messages.at s ON messages.store = s.id '
            'CROSS JOIN broadcast'
        )
        self.assertEqual(
            temporal['query'],
            'SELECT * FROM messages JOIN __mage_join_0 AS "Products" '
            'ON messages.__mage_row = "Products".__mage_row '
            'LEFT OUTER JOIN __mage_join_1 s ON messages.__mage_row = s.__mage_row '
            'CROSS JOIN broadcast',
        )
        self.assertEqual(
            [(j['history'], j['key'], j['match'], j['as_of']) for j in temporal['joins']],
            [('Products', 'product_id', 'id', None), ('stores', 'store', 'id', 'at')],
        )

    def test_the_joined_tables_own_tests_in_on_filter_it_before_the_join(self):
        temporal = sql.temporal_of(self.QUERY.replace(
            'ON o.product_id = p.id',
            "ON (o.product_id = p.id) AND p.region = 'EU' AND (p.price > 1 OR p.active)",
        ))
        self.assertEqual(
            ' '.join(temporal['query'].split()),
            'SELECT o.order_id, p.price, p.name AS product FROM messages AS o '
            'LEFT JOIN (SELECT * FROM __mage_join_0 AS p WHERE (p.region = \'EU\') AND '
            '((p.price > 1 OR p.active))) AS p ON o.__mage_row = p.__mage_row '
            'WHERE o.amount > 1',
        )
        self.assertEqual((temporal['joins'][0]['key'], temporal['joins'][0]['match']),
                         ('product_id', 'id'))

    def test_what_is_not_built_is_refused_with_the_reason(self):
        cases = [
            (self.QUERY.replace('LEFT JOIN', 'FULL OUTER JOIN'),
             'FULL OUTER JOIN ... FOR SYSTEM_TIME is not built'),
            (self.QUERY.replace('o.ordered_at', 'p.valid_from'), 'AS OF p.valid_from'),
            (self.QUERY.replace('o.product_id = p.id', 'o.product_id = p.id OR p.id = 1'),
             "test the messages' columns in WHERE"),
            (self.QUERY.replace('o.product_id = p.id', 'o.product_id = p.id AND o.amount > 5'),
             "test the messages' columns in WHERE"),
            (self.QUERY.replace('o.product_id = p.id', 'p.id = 1'), 'it has 0'),
            (self.QUERY.replace('o.product_id = p.id', 'o.product_id = q.id'),
             'name the key as o.<field> = p.<column>'),
            (self.QUERY.replace('{{ df_1 }} AS o', 'orders AS o'),
             'reads messages in FROM'),
            ('SELECT * FROM messages WHERE id IN (SELECT id FROM h FOR SYSTEM_TIME AS OF '
             'PROCTIME())', "joins the query's own messages"),
        ]
        for query, expected in cases:
            with self.subTest(expected):
                with self.assertRaises(sql.StreamSqlError) as caught:
                    sql.temporal_of(query)
                self.assertIn(expected, str(caught.exception))

    def test_a_run_without_a_history_reader_says_what_it_needs(self):
        with self.assertRaises(sql.StreamSqlError) as caught:
            sql.run(self.QUERY, [dict(order_id=1)])
        self.assertIn("block's io_config.yaml profile", str(caught.exception))


class FakeHistories:
    """Histories with the rows of each table by key, its columns as information_schema's."""

    def __init__(self, tables):
        self.tables = tables
        self.asked = []

    def columns(self, history):
        return self.tables[history][0]

    def rows(self, join, messages):
        self.asked.append((join['history'], join['as_of'], len(messages)))
        rows = self.tables[join['history']][1]
        return [rows.get(m.get(join['key'])) for m in messages]


class TemporalJoinRunTest(unittest.TestCase):
    """The editor runs a temporal join as the engine does (stream_sql.rs run_with)."""

    COLUMNS = [('id', 'integer'), ('name', 'text'), ('price', 'numeric'),
               ('tags', 'jsonb'), ('valid_from', 'timestamp with time zone'),
               ('valid_to', 'timestamp with time zone'), ('_mage_deleted', 'boolean')]
    MESSAGES = [
        dict(order_id=1, product_id=7, amount=2, ordered_at='2026-11-02T00:00:00Z'),
        dict(order_id=2, product_id=8, amount=5, ordered_at='2026-11-02T00:00:00Z'),
        dict(order_id=3, product_id=7, amount=1, ordered_at='2026-11-02T00:00:00Z'),
    ]

    def histories(self, rows=None):
        rows = {7: dict(id=7, name='tea', price=4, tags=['hot'], valid_from='2026-11-01',
                        valid_to=None, _mage_deleted=False)} if rows is None else rows
        return FakeHistories({'shop.products_history': (self.COLUMNS, rows)})

    def test_left_join_keeps_a_message_without_a_version_and_join_drops_it(self):
        histories = self.histories()
        rows = sql.run(TemporalJoinSqlTest.QUERY, self.MESSAGES, histories=histories)
        # A join keeps no order, in the engine either: ORDER BY when it matters.
        self.assertEqual(sorted(rows, key=lambda row: row['order_id']), [
            dict(order_id=1, price=4.0, product='tea'),
            dict(order_id=2, price=None, product=None),
        ])
        self.assertEqual(histories.asked, [('shop.products_history', 'ordered_at', 3)])
        inner = TemporalJoinSqlTest.QUERY.replace('LEFT JOIN', 'JOIN')
        self.assertEqual(sql.run(inner, self.MESSAGES, histories=self.histories()),
                         [dict(order_id=1, price=4.0, product='tea')])

    def test_select_star_loses_the_link_and_types_follow_postgresql(self):
        rows = sql.run(
            'SELECT * FROM {{ df_1 }} AS o JOIN shop.products_history FOR SYSTEM_TIME AS OF '
            'o.ordered_at AS p ON o.product_id = p.id', self.MESSAGES[:1],
            histories=self.histories(),
        )
        self.assertEqual(len(rows), 1)
        self.assertFalse([name for name in rows[0] if name.startswith('__mage_row')], rows)
        self.assertEqual(rows[0]['price'], 4.0)
        self.assertEqual(rows[0]['tags'], '["hot"]')

    def test_a_batch_without_versions_still_has_the_history_columns(self):
        rows = sql.run(TemporalJoinSqlTest.QUERY, self.MESSAGES, histories=self.histories({}))
        self.assertEqual([row['price'] for row in rows], [None, None])

    def test_two_joins_and_a_test_of_the_joined_columns(self):
        histories = self.histories()
        rows = sql.run(
            'SELECT o.order_id, a.name AS then_name, b.price AS now_price '
            'FROM {{ df_1 }} AS o '
            'LEFT JOIN shop.products_history FOR SYSTEM_TIME AS OF o.ordered_at AS a '
            '  ON o.product_id = a.id '
            'LEFT JOIN shop.products_history FOR SYSTEM_TIME AS OF PROCTIME() AS b '
            '  ON o.product_id = b.id AND b.price > 10 '
            'ORDER BY o.order_id', self.MESSAGES, histories=histories,
        )
        self.assertEqual(rows, [
            dict(order_id=1, then_name='tea', now_price=None),
            dict(order_id=2, then_name=None, now_price=None),
            dict(order_id=3, then_name='tea', now_price=None),
        ])
        self.assertEqual([as_of for _, as_of, _ in histories.asked], ['ordered_at', None])


class KeyTextTest(unittest.TestCase):
    def test_keys_and_times_match_as_the_engine_writes_them(self):
        self.assertEqual(sql.joins._key_text('a'), 'a')
        self.assertEqual(sql.joins._key_text(7), '7')
        self.assertEqual(sql.joins._key_text(1.5), '1.5')
        self.assertEqual(sql.joins._key_text(True), 'true')
        for value in (None, {}, [1]):
            self.assertIsNone(sql.joins._key_text(value))

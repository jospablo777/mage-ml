"""
I-1081: Snowflake's export with if_exists='replace' dropped the table every time (grants,
clustering and the views on it were lost, and a view made the drop fail) and ignored
drop_table_on_replace. It replaces the rows in one transaction now, through a temporary
table, unless drop_table_on_replace=True.
"""
from unittest.mock import MagicMock, patch

import pandas as pd

from mage_ai.io.snowflake import Snowflake
from mage_ai.tests.base_test import TestCase

FRAME = pd.DataFrame({'ID': [1, 2], 'AMOUNT': [9.99, 5.5]})


class SnowflakeReplaceTest(TestCase):
    def export(self, fail_on=None, **kwargs):
        statements = self.statements = []
        cursor = MagicMock()
        cursor.rowcount = 1  # the table exists

        def execute(sql, timeout=None):
            statements.append(sql)
            if fail_on and sql.startswith(fail_on):
                raise RuntimeError('the insert failed')

        cursor.execute.side_effect = execute
        client = Snowflake(account='a', user='u', password='p', verbose=False)
        client._ctx = MagicMock()
        client._ctx.cursor.return_value.__enter__.return_value = cursor
        with patch('mage_ai.io.snowflake.write_pandas') as write_pandas:
            client.export(FRAME, 'ORDERS', database='DB', schema='S', if_exists='replace',
                          verbose=False, **kwargs)
        return statements, write_pandas

    def test_replace_keeps_the_table_and_swaps_its_rows_in_one_transaction(self):
        statements, write_pandas = self.export()
        self.assertFalse([s for s in statements if s.startswith('DROP TABLE "S"."ORDERS"')])
        temporary = write_pandas.call_args.args[2]
        self.assertTrue(temporary.startswith('temp_ORDERS_'))
        self.assertEqual(write_pandas.call_args.kwargs['table_type'], 'temp')
        swap = statements[statements.index('BEGIN'):]
        self.assertEqual(swap[:4], [
            'BEGIN',
            'DELETE FROM "S"."ORDERS"',
            f'INSERT INTO "S"."ORDERS" ("ID", "AMOUNT") SELECT "ID", "AMOUNT" '
            f'FROM "S"."{temporary}"',
            'COMMIT',
        ])
        self.assertEqual(swap[4], f'DROP TABLE IF EXISTS "S"."{temporary}"')

    def test_a_failed_insert_rolls_back_and_keeps_the_rows(self):
        with self.assertRaisesRegex(RuntimeError, 'the insert failed'):
            self.export(fail_on='INSERT INTO')
        swap = self.statements[self.statements.index('BEGIN'):]
        self.assertEqual(swap[:2], ['BEGIN', 'DELETE FROM "S"."ORDERS"'])
        self.assertIn('ROLLBACK', swap)
        self.assertNotIn('COMMIT', swap)
        self.assertTrue(swap[-1].startswith('DROP TABLE IF EXISTS "S"."temp_ORDERS_'))

    def test_drop_table_on_replace_drops_it_as_before(self):
        statements, write_pandas = self.export(drop_table_on_replace=True)
        self.assertIn('DROP TABLE "S"."ORDERS"', statements)
        self.assertNotIn('BEGIN', statements)
        self.assertNotIn('drop_table_on_replace', write_pandas.call_args.kwargs)

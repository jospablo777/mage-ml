"""What a block's first parameter gets, by its type hint (F-35)."""
import contextlib
import io
import unittest
from typing import Optional

import pandas as pd
import polars as pl
import pyarrow as pa

from mage_ai.shared.typed_inputs import as_hinted, check_names

FRAME = pd.DataFrame({'id': pd.array([1, None], dtype='Int64'), 'name': ['a', 'b']})


class NamesTest(unittest.TestCase):
    def test_a_variable_with_the_name_of_a_parameter_that_gets_an_output(self):
        def total(sales, rate=1, *args, **kwargs): ...
        def only_by_position(sales, /, **kwargs): ...

        with self.assertRaisesRegex(TypeError, r'`sales` is the parameter of total\(\) that '
                                               'receives an output, and the run also has a '
                                               'variable with that name'):
            check_names(total, [1], {'sales': 2026, 'rate': 2})
        # rate gets the variable: only one output arrives.
        check_names(total, [1], {'rate': 2})
        check_names(only_by_position, [1], {'sales': 2026})
        check_names(total, [], {'sales': 2026})
        check_names(total, [1], None)


class TypedInputsTest(unittest.TestCase):
    def given(self, function, *args, **kwargs):
        return as_hinted(function, list(args), kwargs or None)

    def test_a_polars_hint_gets_polars(self):
        def plain(sales: pl.DataFrame, **kwargs): ...
        def text(sales: 'pl.DataFrame', *args): ...
        def optional(sales: Optional[pl.DataFrame] = None): ...
        def union(sales: 'polars.DataFrame | None'): ...  # noqa: F821

        for function in (plain, text, optional, union):
            with self.subTest(function=function.__name__):
                [found], _ = self.given(function, FRAME)
                self.assertIsInstance(found, pl.DataFrame)
                self.assertEqual(found['id'].to_list(), [1, None])
                self.assertEqual(found.schema['id'], pl.Int64)

        def lazy(sales: pl.LazyFrame): ...
        self.assertIsInstance(self.given(lazy, FRAME)[0][0], pl.LazyFrame)
        self.assertIsInstance(self.given(plain, pa.table({'a': [1]}))[0][0], pl.DataFrame)

    def test_each_parameter_by_its_own_hint(self):
        def block(first: pl.DataFrame, second, *others: pl.DataFrame, by_name: pl.DataFrame,
                  **kwargs): ...

        found, kwargs = self.given(block, FRAME, FRAME, FRAME, by_name=FRAME, run=FRAME)
        self.assertEqual([type(f) for f in found], [pl.DataFrame, pd.DataFrame, pl.DataFrame])
        self.assertIsInstance(kwargs['by_name'], pl.DataFrame)
        self.assertIs(kwargs['run'], FRAME)

    def test_other_hints_and_values_change_nothing(self):
        def pandas_hint(df: pd.DataFrame, **kwargs): ...
        def no_hint(df, **kwargs): ...
        def polars_hint(df: pl.DataFrame): ...

        polars = pl.DataFrame({'a': [1]})
        # MageML's templates hint pandas, and take Polars tables.
        self.assertIs(self.given(pandas_hint, polars)[0][0], polars)
        self.assertIs(self.given(no_hint, FRAME)[0][0], FRAME)
        for value in (polars, None, [FRAME], {'a': 1}):
            self.assertIs(self.given(polars_hint, value)[0][0], value)

    def test_a_named_index_is_a_column(self):
        def block(df: pl.DataFrame): ...

        [found], _ = self.given(block, FRAME.assign(k=[7, 8]).set_index('k'))
        self.assertEqual(found['k'].to_list(), [7, 8])

    def test_a_table_polars_cannot_hold_arrives_as_it_is(self):
        def block(df: pl.DataFrame): ...

        mixed = pd.DataFrame({'a': [object(), 'text']})
        with contextlib.redirect_stderr(io.StringIO()) as log:
            self.assertIs(self.given(block, mixed)[0][0], mixed)
        self.assertIn('arrives as it is', log.getvalue())

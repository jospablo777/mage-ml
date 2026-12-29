"""
What a block surely reads from its input (orchestration/column_reads.py): a column that the
block makes, or that comes from another table, is never one of its reads, since the check that
uses them can stop a compile.
"""
import contextlib
import itertools
import random
import re
import textwrap
import unittest

import pandas as pd
import polars as pl

from mage_ai.orchestration.column_reads import column_reads

# What the code does: its lines, and the columns of `df` that it surely reads.
CASES = {
    'expression in a variable, column made later': ('''
    rate = pl.col('rate')
    return df.with_columns(rate=pl.col('amount') / 2).with_columns(total=rate * 2)
    ''', {'amount'}),
    'expression in a variable, a missing column': ('''
    rate = pl.col('rate')
    return df.with_columns(total=rate * 2)
    ''', {'rate'}),
    'list of expressions': ('''
    made = [pl.col('a').alias('b'), (pl.col('c') * 2).alias('d')]
    return df.with_columns(made).filter(pl.col('b') > pl.col('d'))
    ''', {'a', 'c'}),
    'unpacked list of expressions': ('''
    made = [pl.col('a').alias('b')]
    return df.with_columns(*made).filter(pl.col('b') > 1)
    ''', {'a'}),
    'with_columns keyword, then read': ('''
    return df.with_columns(total=pl.col('amount') * 2).filter(pl.col('total') > 3)
    ''', {'amount'}),
    'select keyword, then read': ('''
    return df.select(total=pl.col('amount') * 2).filter(pl.col('total') > 3)
    ''', {'amount'}),
    'agg keyword, then read': ('''
    return df.group_by('k').agg(n=pl.len(), v=pl.col('value').sum()).filter(pl.col('n') > 3)
    ''', {'value'}),
    'agg len without a name': ('''
    return df.group_by('k').agg(pl.len()).filter(pl.col('len') > 3)
    ''', set()),
    'group by a new key': ('''
    return (df.group_by(pl.col('at').dt.date().alias('day')).agg(pl.col('v').sum())
            .sort(pl.col('day')))
    ''', {'at', 'v'}),
    'rename, then read': ('''
    return df.rename({'a': 'b'}).filter(pl.col('b') > 3)
    ''', set()),
    'rename from a variable': ('''
    return df.rename(NAMES).filter(pl.col('b') > 3)
    ''', set()),
    'with_row_index, then read': ('''
    return df.with_row_index('row').filter(pl.col('row') > 3)
    ''', set()),
    'with_row_index, no name': ('''
    return df.with_row_index().filter(pl.col('index') > 3)
    ''', set()),
    'join with a file, then read': ('''
    rates = pl.read_parquet('rates.parquet')
    return df.join(rates, on='currency').with_columns(usd=pl.col('amount') * pl.col('rate'))
    ''', set()),
    'other frame in the block': ('''
    rates = pl.read_parquet('rates.parquet').filter(pl.col('valid'))
    return df.join(rates, on='currency')
    ''', set()),
    'other frame inside an expression': ('''
    allowed = pl.scan_csv('allowed.csv')
    return df.filter(pl.col('id').is_in(allowed.select(pl.col('n')).collect()['n']))
    ''', {'id'}),
    'frame made by the block': ('''
    calendar = pl.DataFrame({'day': [1, 2]}).with_columns(week=pl.col('day') // 7)
    return df.join(calendar, on='day')
    ''', set()),
    'unnest, then read': ('''
    return df.unnest('address').filter(pl.col('city') == 'x')
    ''', set()),
    'pivot, then read': ('''
    return df.pivot(on='m', index='k', values='v').with_columns(total=pl.col('jan'))
    ''', set()),
    'name.suffix': ('''
    return (df.with_columns(pl.col('a').rolling_mean(3).name.suffix('_mean'))
            .filter(pl.col('a_mean') > 0))
    ''', {'a'}),
    'aliases in a loop': ('''
    return (df.with_columns([pl.col('a').shift(n).alias(f'lag_{n}') for n in (1, 7)])
            .filter(pl.col('lag_1') > 0))
    ''', {'a'}),
    'columns added in a for': ('''
    for n in (1, 7):
        df = df.with_columns(pl.col('a').shift(n).alias(f'lag_{n}'))
    return df.filter(pl.col('lag_1') > 0)
    ''', set()),
    'columns added in place in a for': ('''
    for n in (1, 7):
        df[f'lag_{n}'] = df['a'].shift(n)
    return df['lag_1']
    ''', set()),
    'a column added in a for, read at its start': ('''
    for n in (1, 7):
        if n > 1:
            print(df['x'])
        df['x'] = n
    return df
    ''', set()),
    'regular expression and star': ('''
    return df.select(pl.col('^total_.*$'), pl.col('*'))
    ''', set()),
    'a true missing read': ('''
    return df.with_columns(total=pl.col('amount') * pl.col('missing'))
    ''', {'amount', 'missing'}),
    'made and read in one with_columns': ('''
    return df.with_columns(a=pl.col('x') * 2, b=pl.col('a') + 1)
    ''', {'a', 'x'}),
    'made again from itself': ('''
    return df.with_columns(amount=pl.col('amount').cast(pl.Float64)).filter(pl.col('amount') > 1)
    ''', {'amount'}),
    'alias on the lines of a chain': ('''
    return (
        df.with_columns(
            (pl.col('amount') * 2)
            .alias('total')
        )
        .filter(pl.col('total') > 1)
    )
    ''', {'amount'}),
    'lazy and collect': ('''
    plan = df.lazy().filter(pl.col('status') == 'ok')
    return plan.with_columns(n=pl.len()).collect().sort(pl.col('n'))
    ''', {'status'}),
    'when, then, otherwise': ('''
    size = pl.when(pl.col('a') > 1).then(pl.lit('x')).otherwise(pl.col('b')).alias('c')
    return df.with_columns(size).filter(pl.col('c') == 'x')
    ''', {'a', 'b'}),
    'a helper of the project': ('''
    df = add_features(df)
    return df.filter(pl.col('feature') > 1)
    ''', set()),
    'a helper that changes it in place': ('''
    add_features(df)
    return df['feature']
    ''', set()),
    'pandas: reads, writes': ('''
    df['total'] = df['amount'] * df['qty']
    return df[['total', 'discount']]
    ''', {'amount', 'discount', 'qty'}),
    'pandas: assign': ('''
    return df.assign(score=1)['score']
    ''', set()),
    'pandas: assign from a dict': ('''
    df = df.assign(**new)
    return df['score']
    ''', set()),
    'pandas: bound again': ('''
    df = df.merge(other, on='id')
    return df['region']
    ''', set()),
    'pandas: rename in place': ('''
    df.rename(columns={'a': 'b'}, inplace=True)
    return df['b']
    ''', set()),
    'pandas: reset_index in place': ('''
    df.reset_index(inplace=True)
    return df['index']
    ''', set()),
    'pandas: insert': ('''
    df.insert(0, 'first', 1)
    return df['first']
    ''', set()),
    'pandas: columns set': ('''
    df.columns = ['a', 'b']
    return df['a']
    ''', set()),
    'pandas: loc': ('''
    df.loc[df['amount'] > 1, 'big'] = True
    return df['big']
    ''', {'amount'}),
    'pandas: two names of one table': ('''
    out = df
    out['x'] = 1
    return df['x']
    ''', set()),
    'pandas: a copy does not change the input': ('''
    out = df.copy()
    out['x'] = 1
    return df['x']
    ''', {'x'}),
    'pandas: groupby and agg': ('''
    out = df.groupby('k').agg(n=('v', 'sum')).reset_index()
    return out['n']
    ''', set()),
    'pandas: filter by a mask': ('''
    good = df[df['status'] == 'ok']
    return good['nope']
    ''', {'nope', 'status'}),
    'pandas: a mask, then a new column': ('''
    good = df[df['status'] == 'ok']
    good['x'] = 1
    return good['x']
    ''', {'status'}),
    'looked for before it is read': ('''
    if 'discount' in df.columns:
        df['total'] = df['amount'] - df['discount']
    return df
    ''', set()),
    'expected to be missing': ('''
    try:
        x = df['discount']
    except KeyError:
        x = 0
    return df['amount'] - x
    ''', {'amount'}),
    'made in one branch': ('''
    if kwargs.get('tax'):
        df['tax'] = 1
    return df['tax']
    ''', set()),
    'made in both branches': ('''
    if kwargs.get('tax'):
        df = df.with_columns(tax=pl.lit(1))
    else:
        df = df.with_columns(tax=pl.lit(0))
    return df.filter(pl.col('tax') > pl.col('floor'))
    ''', {'floor'}),
    'an inner function with the same name': ('''
    def clean(df):
        return df['other']
    return clean(load())
    ''', set()),
    'walrus': ('''
    return (big := df.filter(pl.col('a') > 1)).with_columns(b=pl.col('zz'))
    ''', {'a', 'zz'}),
    'augmented': ('''
    df['n'] += 1
    return df
    ''', {'n'}),
    'select literal': ('''
    return df.select(pl.lit(1)).filter(pl.col('literal') > 0)
    ''', set()),
    'a column of an expression function': ('''
    return df.with_columns(zscore('a')).filter(pl.col('a_z') > 1)
    ''', set()),
    'struct unnest': ('''
    return df.with_columns(pl.col('s').struct.unnest()).filter(pl.col('inner') > 1)
    ''', {'s'}),
    'match': ('''
    match kwargs.get('kind'):
        case 'a':
            df = df.with_columns(k=pl.lit(1))
        case _:
            pass
    return df.filter(pl.col('k') > 1)
    ''', set()),
    'pl.concat of the input': ('''
    df = pl.concat([df, df], how='diagonal')
    return df.filter(pl.col('zz') > 1)
    ''', set()),
    'with a context': ('''
    with pl.Config(tbl_rows=5):
        print(df.select(pl.col('a')))
    return df
    ''', {'a'}),
    'an expression made in two steps': ('''
    e = pl.col('a').alias('b')
    e = e * 2
    return df.with_columns(e).filter(pl.col('b') > pl.col('zz'))
    ''', {'a', 'zz'}),
    'names from a dict': ('''
    return (df.with_columns(**{f'lag_{n}': pl.col('a').shift(n) for n in (1, 7)})
            .filter(pl.col('lag_1') > 0))
    ''', {'a'}),
    'pl.all, then a missing one': ('''
    return df.with_columns(pl.all().fill_null(0)).filter(pl.col('zz') > 0)
    ''', {'zz'}),
    'pl.all with a suffix': ('''
    return df.with_columns(pl.all().name.suffix('_x')).filter(pl.col('a_x') > 0)
    ''', set()),
    'an expression of a branch': ('''
    price = pl.col('net') if kwargs.get('untaxed') else pl.col('gross')
    return df.with_columns(price=price * 2)
    ''', {'gross', 'net'}),
    'a table shown first': ('''
    df.describe()
    df.head()
    return df.filter(pl.col('a') > 1)
    ''', set()),
    'element of a list column': ('''
    return df.with_columns(pl.col('scores').list.eval(pl.col('') * 2).alias('twice'))
    ''', {'scores'}),
    'over': ('''
    share = pl.col('v') / pl.col('v').sum().over('k')
    return df.with_columns(share.alias('share')).sort(pl.col('share'))
    ''', {'v'}),
    'negated': ('''
    return df.filter(~pl.col('ok') & (pl.col('n') > 1))
    ''', {'n', 'ok'}),
    'a variable that is not an expression': ('''
    limit = kwargs.get('limit', 3)
    return df.filter(pl.col('n') > limit).with_columns(m=pl.col('zz'))
    ''', {'n', 'zz'}),
    'an unknown argument': ('''
    return df.with_columns(EXTRA).filter(pl.col('zz') > 1)
    ''', set()),
    'chained variables': ('''
    a = df.filter(pl.col('x') > 1)
    b = a.with_columns(y=pl.col('x') * 2)
    c = b.group_by('k').agg(pl.col('y').sum().alias('total'))
    return c.sort(pl.col('total'), descending=True).join(a, on='k').filter(pl.col('anything') > 1)
    ''', {'x'}),
    'from pandas to Polars': ('''
    return pl.from_pandas(df).group_by('k').agg(total=pl.col('amount').sum())
    ''', {'amount'}),
    'from pandas with its index': ('''
    return pl.from_pandas(df, include_index=True).filter(pl.col('index') > 1)
    ''', set()),
    'a lambda that makes expressions': ('''
    is_type = lambda name: pl.col('kind') == name
    return df.group_by('k').agg(sales=is_type('sale').sum()).filter(pl.col('sales') > 1)
    ''', {'kind'}),
    'read in the call that gets the table': ('''
    train, test = train_test_split(df, stratify=df['left'])
    return train['left']
    ''', {'left'}),
    'read after a helper changed it': ('''
    return df.assign(x=helper(df))['made_by_helper']
    ''', set()),
    'another output of the block': ('''
    return df[0]['a'] + df[1]['b'] + df[-1]['c']
    ''', set()),
    'one of several outputs, by a name': ('''
    for i in range(2):
        print(df[i]['a'])
    ''', set()),
    'the first rows': ('''
    return df[:10]['a']
    ''', {'a'}),
    'columns from a list and a constant': ('''
    return df[['id', 'at'] + MORE]['id']
    ''', {'id'}),
    'pandas: a column of two levels': ('''
    return df['a', 'b']
    ''', set()),
    'looked for as a set': ('''
    if {'a', 'b'} <= set(df.columns):
        return df['a'] + df['b']
    return df['c']
    ''', set()),
    'pandas: a column over itself': ('''
    df['email'] = df['email'].str.lower()
    return df
    ''', {'email'}),
    'made in a loop over two tables': ('''
    for frame in (df, other):
        frame['total'] = frame['price'] * 2
    return df['total']
    ''', set()),
    'made in a loop over a list with a name': ('''
    frames = [df, other]
    for frame in frames:
        frame['total'] = 1
    return df['total']
    ''', set()),
    'made in a comprehension': ('''
    [frame.insert(0, 'total', 1) for frame in (df, other)]
    return df['total']
    ''', set()),
    'made in every turn of a loop': ('''
    for rate in RATES:
        df['total'] = df['price'] * rate
    return df['total']
    ''', {'price'}),
    'made by a helper that gets a list': ('''
    add_totals([df, other])
    return df['total']
    ''', set()),
    'made through a dict': ('''
    state = {}
    state['orders'] = df
    state['orders']['total'] = 1
    return df['total']
    ''', set()),
    'made in one of two tables': ('''
    table = df if kwargs.get('first') else other
    table['total'] = 1
    return df['total']
    ''', set()),
    'made by pipe': ('''
    out = df.pipe(add_total)
    return df['total']
    ''', set()),
    'made by a nested function': ('''
    def add():
        df['total'] = df['price'] * 2
    add()
    return df['total']
    ''', set()),
    'made by a nested function that comes before the table': ('''
    def add():
        table['total'] = 1
    table = df.head()
    add()
    return table['total']
    ''', set()),
    'a nested function that only reads': ('''
    def of(kind):
        return df[df['kind'] == kind]
    return of('sale'), df['amount']
    ''', {'amount'}),
    'made by a lambda': ('''
    add = lambda: df.insert(0, 'total', 1)
    add()
    return df['total']
    ''', set()),
    'made by code in a string': ('''
    exec("df['total'] = 1")
    return df['total']
    ''', set()),
    'allowed to be missing': ('''
    with contextlib.suppress(KeyError):
        return df['total']
    return df
    ''', set()),
    'the older name in the handler': ('''
    try:
        return df['total']
    except KeyError:
        return df['total_amount']
    ''', set()),
    'looked for in a list': ('''
    missing = [name for name in ['discount', 'price'] if name not in df.columns]
    if missing:
        raise ValueError(missing)
    return df['discount'] * df['units']
    ''', {'units'}),
    'looked for, and the answer kept': ('''
    has_rate = 'rate' in df.columns
    if has_rate:
        df['net'] = df['amount'] * df['rate']
    return df
    ''', set()),
    'looked for in an expression': ('''
    return df['amount'] * df['rate'] if 'rate' in df.columns else df
    ''', set()),
    'returned without it': ('''
    if 'discount' not in df.columns:
        return df
    return df['amount'] * df['rate']
    ''', set()),
    'a variable chooses the branch': ('''
    if kwargs.get('mode') in ('full', 'all'):
        return df['details']
    return df
    ''', {'details'}),
    'the import guard looks for no column': ('''
    if 'transformer' not in globals():
        raise RuntimeError
    return df.sort_values('day')['day']
    ''', {'day'}),
    'after a branch that returns': ('''
    if df.empty:
        df['total'] = 0
        return df
    return df['total']
    ''', {'total'}),
    'after a concat': ('''
    both = pd.concat([df, other])
    return both['total'], df['day']
    ''', {'day'}),
    'with a new index': ('''
    return df.dropna().reset_index(drop=True)['day']
    ''', {'day'}),
}

# What a random block is made of. t and u are tables, n a table's name, c a column, m a column
# that the block may make, x a value and body some more of these.
PANDAS = '''
{n} = {t}
{n} = {t}.copy()
{n} = {t}.assign({m}={x})
{n} = {t}.assign({m}=lambda d: d['{c}'] * 2)
{n} = {t}.rename(columns={{'{c}': '{m}'}})
{n} = {t}[{t}['{c}'] > 0]
{n} = {t}[['{c}', '{m}']]
{n} = {t}.reset_index(drop=True)
{n} = {t}.merge({u}, how='cross')
{n} = pd.concat([{t}, {u}])
{n} = {t} if {flag} else {u}
{n} = [{t}, {u}][0]
{n} = helper({t})
{n} = {t}.pipe(helper)
{t}['{m}'] = {x}
{t}['{c}'] += 1
{t}.loc[:, '{m}'] = 1
{t}.columns = list({t}.columns)
del {t}['{c}']
helper({t})
[helper(frame) for frame in [{t}, {u}]]
(lambda: helper({t}))()
out.append({t}['{c}'].sum())
for frame in ({t}, {u}):|    frame['{m}'] = 1
state = dict(k={t})|state['k']['{m}'] = 1
def add():|    {t}['{m}'] = 1|add()
if '{c}' in {t}.columns:|    out.append({t}['{c}'].sum())
if all(w in {t}.columns for w in ['{c}', '{m}']):|    out.append({t}['{c}'].sum())
with contextlib.suppress(KeyError):|    {body}
try:|    {body}|except KeyError:|    {body}
if {flag}:|    {body}
if {flag}:|    {body}|else:|    {body}
for turn in range(2):|    {body}
'''.strip().splitlines()
POLARS = '''
{n} = {t}
{n} = {t}.with_columns({m}={x})
{n} = {t}.with_columns({x}, (pl.col('{c}') * 2).alias('{m}'))
{n} = {t}.select(pl.col('{c}'), {m}={x})
{n} = {t}.rename({{'{c}': '{m}'}})
{n} = {t}.filter(pl.col('{c}') > 0)
{n} = {t}.group_by('{c}').agg({m}=pl.col('{c}').sum())
{n} = {t}.join({u}, how='cross')
{n} = {t}.lazy().filter(pl.col('{c}') > 0).collect()
{n} = {t}.with_columns(pl.all().name.suffix('_x'))
{n} = {t}.with_columns(kept)
{n} = {t}.with_columns(*many)
{n} = {t}.pipe(polars_helper)
{n} = {t} if {flag} else {u}
kept = pl.col('{c}') * 3
kept = (pl.col('{c}') * 3).alias('{m}')
many = [pl.col('{c}').alias('{m}'), kept]
out.append({t}['{c}'].sum())
out.append({t}.select(pl.col('{c}').sum()))
for column in ['{c}']:|    if column in {t}.columns:|        out.append({t}['{c}'].sum())
try:|    {body}|except (KeyError, pl.exceptions.PolarsError):|    {body}
if {flag}:|    {body}|else:|    {body}
for turn in range(2):|    {body}
'''.strip().splitlines()
GIVEN, MADE = ['a', 'b', 'c'], ['n', 'm']


class RandomBlock:
    """The code of a block with two inputs, made at random, and what it does when it runs."""

    def __init__(self, seed: int):
        self.random = random.Random(seed)
        self.polars = seed % 2 == 0
        self.tables, self.flags = ['df', 'other'], 0
        lines = [line for _ in range(self.random.randint(2, 6)) for line in self.statement()]
        self.code = '\n'.join([
            '@transformer', 'def transform(df, other, *args, **kwargs):',
            '    flags, out, kept, many = kwargs["flags"], [], pl.lit(1), [pl.lit(1).alias("m")]',
            *('    ' + line for line in lines),
            f"    return out, {self.random.choice(self.tables)}['{self.column()}'].sum()", ''])

    def column(self) -> str:
        return self.random.choice(GIVEN + MADE)

    def statement(self, depth: int = 0) -> list:
        templates = POLARS if self.polars else PANDAS
        template = self.random.choice(
            [s for s in templates if depth < 2 or '{body}' not in s])
        known = list(self.tables)
        lines = []
        for line in template.split('|'):
            indent = line[:len(line) - len(line.lstrip())]
            if line.strip() == '{body}':
                lines += [indent + inner for inner in self.statement(depth + 1)]
                # A name bound in there may not exist after it.
                self.tables = list(known)
            else:
                self.bound = []
                lines.append(re.sub(r'(?<!{){(\w+)}', lambda found: self.part(found[1]), line))
                self.tables += [name for name in self.bound if name not in self.tables]
        return [line.replace('{{', '{').replace('}}', '}') for line in lines]

    def part(self, name: str) -> str:
        if name in 'tu':
            return self.random.choice(self.tables)
        if name in 'cm':
            return self.column() if name == 'c' else self.random.choice([*MADE, 'a'])
        if name == 'flag':
            self.flags += 1
            return f'flags[{self.flags - 1}]'
        if name == 'n':
            self.bound = [self.random.choice([*self.tables, f'table_{len(self.tables)}'])]
            return self.bound[0]
        column = self.column()
        return self.random.choice(
            [f"pl.col('{column}') * 2", 'pl.lit(1)', 'kept'] if self.polars
            else [f"{self.random.choice(self.tables)}['{column}'] * 2", '1'])

    def run(self, columns: dict, flags: tuple):
        """How it ends with these columns in its inputs: the error and its line, or None."""
        def helper(frame):
            frame['n'], frame['m'] = 1, 2
            return frame

        names = dict(
            contextlib=contextlib, helper=helper, pd=pd, pl=pl, transformer=lambda f: f,
            polars_helper=lambda frame: frame.with_columns(n=pl.lit(1), m=pl.lit(2)))
        make = pl.DataFrame if self.polars else pd.DataFrame
        exec(compile(self.code, 'block', 'exec'), names)
        try:
            names['transform'](*(make({c: [1.0, 2.0] for c in columns[p]})
                                 for p in ('df', 'other')), flags=flags)
        except Exception as error:
            step, line = error.__traceback__, 0
            while step:
                line = step.tb_lineno if step.tb_frame.f_code.co_filename == 'block' else line
                step = step.tb_next
            return type(error).__name__, line
        return None


class ColumnReadsTest(unittest.TestCase):
    def test_only_columns_that_are_surely_of_the_input(self):
        for name, (body, columns) in CASES.items():
            code = f'@transformer\ndef transform(df, *args, **kwargs):{body}\n'
            with self.subTest(name):
                self.assertEqual(set(column_reads(code).get('df', {})), columns)

    def test_each_input_has_its_own_reads_with_their_first_line(self):
        code = textwrap.dedent('''
            @transformer
            def visits(sessions, customers, *args, **kwargs):
                known = customers.select(pl.col('id'), pl.col('country'))
                long = sessions.filter(pl.col('seconds') > 60).filter(pl.col('seconds') < 900)
                return long.join(known, left_on='customer', right_on='id')
        ''')
        self.assertEqual(column_reads(code), {
            'customers': {'id': 4, 'country': 4}, 'sessions': {'seconds': 5}})

    def test_a_preprocesser_may_add_the_column(self):
        code = textwrap.dedent('''
            @preprocesser
            def add_total(df, *args, **kwargs):
                df['total'] = 1

            @transformer
            def transform(df, *args, **kwargs):
                return df['total']
        ''')
        self.assertEqual(column_reads(code), {})

    def test_a_random_block_fails_without_a_column_that_it_surely_reads(self):
        checked = 0
        for seed in range(400):
            block = RandomBlock(seed)
            reads = column_reads(block.code)
            named = {p: {*GIVEN, *reads.get(p, ())} for p in ('df', 'other')}
            every = {p: {*GIVEN, *MADE} for p in ('df', 'other')}
            for param, column in [(p, c) for p, columns in reads.items() for c in columns]:
                works = differs = False
                for given in (named, every):
                    without = {**given, param: given[param] - {column}}
                    for flags in itertools.product([True, False], repeat=block.flags):
                        ends = block.run(given, flags)
                        works = works or ends is None
                        differs = differs or ends != block.run(without, flags)
                checked += differs
                self.assertTrue(differs or not works, f'{param}[{column!r}] in\n{block.code}')
        self.assertGreater(checked, 150)

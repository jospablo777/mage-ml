"""
The columns that a Python block reads from its inputs, found in its code (columns.py compares
them with what the upstream blocks give).

The code is followed statement by statement, as it would run. Every name that holds a table
says which input the table comes from and which columns the block added to it, so
`pl.col('total')` after `with_columns(total=...)` is the block's own column, and an expression
kept in a variable is read where it is used. After a step that can add columns the code
doesn't name (a join, a pivot, a call to another function), nothing is said about that table.

A read of a column that a data contract doesn't list stops the compilation. So a read is
reported only when it is certain, and one that may be right is left out.
"""
import ast
import itertools
from dataclasses import dataclass, field, replace
from typing import Dict, Iterable, List, Optional, Set, Tuple, Union

DECORATORS = {'transformer', 'data_exporter', 'custom', 'sensor', 'condition'}
FUNCTIONS = (ast.FunctionDef, ast.AsyncFunctionDef)

# Methods whose result has the table's columns, or some of them.
KEEP = {
    'bottom_k', 'cache', 'cast', 'clone', 'collect', 'drop', 'drop_nans', 'drop_nulls',
    'explode', 'fill_nan', 'fill_null', 'filter', 'first', 'gather_every', 'head',
    'interpolate', 'last', 'lazy', 'limit', 'rechunk', 'remove', 'reverse', 'sample',
    'set_sorted', 'shrink_to_fit', 'slice', 'sort', 'tail', 'to_pandas', 'top_k', 'unique',
    # pandas
    'astype', 'convert_dtypes', 'copy', 'drop_duplicates', 'dropna', 'fillna',
    'infer_objects', 'query', 'sort_index', 'sort_values',
}
# Methods whose result also has the columns that their expressions make.
MAKE = {'select', 'select_seq', 'with_columns', 'with_columns_seq'}
# Methods that can add columns to the table itself.
CHANGE = {'insert', 'insert_column', 'pipe', 'replace_column'}
# The name that these give to the row number when the code gives none.
ROW_NUMBERS = {'with_row_count': 'row_nr', 'with_row_index': 'index'}
# Functions of Polars that return a table, not an expression.
POLARS_TABLES = ('align_frames', 'collect_all', 'concat', 'DataFrame', 'from_', 'LazyFrame',
                 'read_', 'scan_', 'Series', 'sql', 'SQLContext')
# Functions that give the table they get, in another library.
CONVERSIONS = {'pd.DataFrame', 'pl.DataFrame', 'pl.LazyFrame', 'pl.from_arrow', 'pl.from_dicts',
               'pl.from_pandas'}
# Functions that don't change the table they get. pandas code passes a table to a helper that
# adds columns to it, so after any other function its columns are not known.
PURE = {'bool', 'display', 'id', 'isinstance', 'len', 'list', 'print', 'repr', 'set', 'sorted',
        'str', 'type'}
PURE_MODULES = {'np', 'numpy', 'pandas', 'pd', 'pl', 'polars'}
# Nodes that make something else of a table. Any other that holds one (a list, `a if x else b`)
# can change it later through another name.
NEW = (ast.Attribute, ast.BinOp, ast.Compare, ast.FormattedValue, ast.UnaryOp, ast.comprehension)
# Where code looks at which columns a table has.
LOOKUPS = {'collect_schema', 'column_names', 'columns', 'dtypes', 'keys', 'schema'}

_keys = itertools.count()


@dataclass(frozen=True)
class Table:
    """A table of the block: the input it comes from and the columns added to it."""
    source: str
    added: frozenset = frozenset()
    # It may have columns that the code doesn't name.
    open: bool = False
    # Two names of one table share the key: what one adds, the other has.
    key: int = field(default_factory=lambda: next(_keys))

    def adding(self, names: Iterable[str], certain: bool = True) -> 'Table':
        """A new table with these columns too."""
        return replace(self, added=self.added | frozenset(names),
                       open=self.open or not certain, key=next(_keys))


@dataclass(frozen=True)
class Grouped:
    """`table.group_by(...)`, whose agg makes a table."""
    table: Table


@dataclass(frozen=True, eq=False)
class Expression:
    """A Polars expression, or a list of them, kept in a variable: its code, and what the names
    in it held then."""
    node: ast.AST
    names: Dict[str, 'Value']


Value = Union[Table, Grouped, Expression, None]


def decorated_function(tree: ast.AST, decorators: Iterable[str] = DECORATORS,
                       ) -> Optional[ast.FunctionDef]:
    for node in ast.walk(tree):
        if isinstance(node, FUNCTIONS):
            for decorator in node.decorator_list:
                name = decorator.func if isinstance(decorator, ast.Call) else decorator
                if isinstance(name, ast.Name) and name.id in decorators:
                    return node
    return None


def strings(node: Optional[ast.AST]) -> List[str]:
    """The strings of `'x'` or `['x', 'y']`; empty for anything else."""
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return [node.value]
    if isinstance(node, (ast.List, ast.Tuple)):
        values = [strings(e) for e in node.elts]
        if all(len(v) == 1 for v in values):
            return [v[0] for v in values]
    return []


def column_reads(code: str) -> Dict[str, Dict[str, int]]:
    """
    Per input parameter of the block's function, the columns it reads that it did not make
    first, each with its line. Empty when the code does not parse.
    """
    try:
        tree = ast.parse(code)
    except SyntaxError:
        return {}
    function = decorated_function(tree)
    if function is None or _changed_elsewhere(tree):
        return {}
    params = [a.arg for a in function.args.posonlyargs + function.args.args]
    reader = _Reader(params, _guarded(tree), _captured(function))
    reader.block(function.body)
    return {p: columns for p, columns in reader.reads.items() if columns}


def _changed_elsewhere(tree: ast.AST) -> bool:
    """Whether code that isn't followed can change the inputs: a string that is run, or a
    @preprocesser, which gets them before the block's function."""
    return any(isinstance(node, ast.Name) and node.id in ('eval', 'exec', 'preprocesser')
               for node in ast.walk(tree))


def _guarded(tree: ast.AST) -> Set[str]:
    """
    Columns that the block may look for before it reads them: `if 'x' in df.columns`, or
    `missing = [c for c in REQUIRED if c not in df.columns]`. When the code looks at which
    columns a table has, they are all its strings but the ones that are themselves a read.
    """
    nodes = list(ast.walk(tree))
    names: Set[str] = set()
    reads: Set[int] = set()
    for node in nodes:
        if isinstance(node, ast.Set):
            names.update(name for element in node.elts for name in strings(element))
        elif isinstance(node, ast.Subscript):
            reads.update(map(id, [node.slice, *getattr(node.slice, 'elts', [])]))
        elif isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute):
            if node.func.attr == 'get' and node.args:
                names.update(strings(node.args[0]))
            elif node.func.attr == 'col':
                for argument in node.args:
                    reads.update(map(id, [argument, *getattr(argument, 'elts', [])]))
    if any(map(_is_lookup, nodes)):
        names.update(node.value for node in nodes if isinstance(node, ast.Constant)
                     and isinstance(node.value, str) and id(node) not in reads)
    return names


def _is_lookup(node: ast.AST) -> bool:
    """Whether the node looks at which columns a table has."""
    if isinstance(node, ast.Attribute):
        return node.attr in LOOKUPS
    if isinstance(node, ast.Call):
        return isinstance(node.func, ast.Name) and node.func.id in ('frozenset', 'hasattr', 'set')
    # 'x' in df, but not `'transformer' not in globals()` or `env in ('dev', 'prod')`.
    return isinstance(node, ast.Compare) and any(
        isinstance(op, (ast.In, ast.NotIn)) and not strings(where)
        and ast.unparse(where) not in ('globals()', 'kwargs', 'os.environ')
        for op, where in zip(node.ops, node.comparators))


def _captured(function: ast.AST) -> Set[str]:
    """Names that a nested function or a lambda uses for more than to read `name[...]`: any
    call of it can change that table."""
    names: Set[str] = set()
    for scope in ast.walk(function):
        if scope is function or not isinstance(scope, (*FUNCTIONS, ast.ClassDef, ast.Lambda)):
            continue
        nodes = list(ast.walk(scope))
        outer = {name for n in nodes if isinstance(n, (ast.Global, ast.Nonlocal))
                 for name in n.names}
        own = {n.id for n in nodes if isinstance(n, ast.Name) and isinstance(n.ctx, ast.Store)}
        own = own - outer | {n.arg for n in nodes if isinstance(n, ast.arg)}
        read = {id(n.value) for n in nodes
                if isinstance(n, ast.Subscript) and isinstance(n.ctx, ast.Load)}
        names |= {n.id for n in nodes if isinstance(n, ast.Name) and id(n) not in read} - own
    return names


def _is_pattern(column: str) -> bool:
    """`pl.col('*')`, `pl.col('')` and `pl.col('^total_.*$')` name no column."""
    return column in ('*', '') or (column.startswith('^') and column.endswith('$'))


def _root(node: ast.AST) -> Tuple[Optional[str], Optional[str]]:
    """The name at the start of a chain and the attribute after it: `pl.col('x').sum()` starts
    with ('pl', 'col')."""
    attribute = None
    while True:
        if isinstance(node, ast.Call):
            node = node.func
        elif isinstance(node, ast.Attribute):
            attribute, node = node.attr, node.value
        elif isinstance(node, ast.Subscript):
            node = node.value
        else:
            return (node.id if isinstance(node, ast.Name) else None), attribute


def _is_polars_table(node: ast.AST) -> bool:
    """`pl.read_csv(...)` and the like, with what follows them."""
    name, attribute = _root(node)
    return name == 'pl' and (attribute or '').startswith(POLARS_TABLES)


def _assigned(statements: Iterable[ast.stmt]) -> Set[str]:
    """Every name that these statements bind."""
    return {
        node.id for statement in statements for node in ast.walk(statement)
        if isinstance(node, ast.Name) and isinstance(node.ctx, ast.Store)
    }


def _is_part(index: ast.expr) -> bool:
    """Whether `df[index]` is a part of the table: some rows, or some columns. Of a block with
    several outputs, `data[1]` is another table."""
    if isinstance(index, ast.BinOp):
        return isinstance(index.op, (ast.BitAnd, ast.BitOr)) or _is_part(index.left)
    if isinstance(index, ast.UnaryOp):
        return isinstance(index.op, (ast.Invert, ast.Not))
    if isinstance(index, ast.Call):
        return isinstance(index.func, ast.Attribute)
    return isinstance(index, (ast.BoolOp, ast.Compare, ast.List, ast.Slice))


def _keyword(call: ast.Call, name: str) -> Optional[ast.expr]:
    return next((k.value for k in call.keywords if k.arg == name), None)


def _is_true(node: Optional[ast.expr]) -> bool:
    return isinstance(node, ast.Constant) and node.value is True


class _Reader:
    def __init__(self, params: List[str], guarded: Set[str], captured: Set[str]):
        self.names: Dict[str, Value] = {p: Table(p, open=p in captured) for p in params}
        self.reads: Dict[str, Dict[str, int]] = {p: {} for p in params}
        self.guarded = guarded
        self.captured = captured
        # Names that hold what a look at the columns of a table gave.
        self.looked: Set[str] = set()
        # Above 0 where a read may not happen, or may fail without failing the block.
        self.uncertain = 0

    def read(self, table: Table, column: str, line: int) -> None:
        if not (self.uncertain or table.open or column in table.added
                or column in self.guarded or _is_pattern(column)):
            self.reads[table.source].setdefault(column, line)

    # Statements

    def block(self, statements: Iterable[ast.stmt]) -> None:
        for statement in statements:
            self.statement(statement)

    def statement(self, node: ast.stmt) -> None:
        if isinstance(node, (*FUNCTIONS, ast.ClassDef)):
            # Called later, with anything (_captured).
            self.names[node.name] = None
        elif isinstance(node, (ast.Assign, ast.AnnAssign, ast.AugAssign)):
            self.assign(node)
        elif isinstance(node, ast.Expr):
            self.discarded(node.value)
        elif isinstance(node, ast.If):
            self.value(node.test)
            if not self.looks(node.test):
                self.branches([node.body, node.orelse])
                return
            # if 'discount' in df.columns: what follows is for the tables that have it.
            self.attempt([node.body, node.orelse])
            if any(isinstance(n, (ast.Break, ast.Continue, ast.Return))
                   for body in (node.body, node.orelse) for s in body for n in ast.walk(s)):
                self.uncertain += 1
        elif isinstance(node, (ast.For, ast.AsyncFor, ast.While)):
            self.value(node.test if isinstance(node, ast.While) else node.iter)
            for name in _assigned([node]):
                self.names[name] = None
            if not isinstance(node, ast.While):
                self.bind(node.target, None)
            # A turn starts with what the one before it left, so the reads come after a first
            # pass that only finds what a turn changes.
            self.attempt([node.body])
            if not self.uncertain:
                after = dict(self.names)
                self.block(node.body)
                self.names = after
            self.branches([node.orelse, []])
        elif isinstance(node, (ast.With, ast.AsyncWith)):
            for item in node.items:
                self.value(item.context_expr)
                if item.optional_vars is not None:
                    self.bind(item.optional_vars, None)
            if any('suppress' in ast.unparse(item.context_expr) for item in node.items):
                self.attempt([node.body])
            else:
                self.block(node.body)
        elif isinstance(node, ast.Try) or type(node).__name__ == 'TryStar':
            if node.handlers:
                # A handler is often there for the missing column, with another name for it.
                self.attempt([node.body])
                self.attempt([node.orelse, *(handler.body for handler in node.handlers)])
            else:
                self.block(node.body)
            self.block(node.finalbody)
        elif isinstance(node, ast.Match):
            self.value(node.subject)
            for name in _assigned([node]):
                self.names[name] = None
            self.branches([case.body for case in node.cases] + [[]])
        else:
            for child in ast.iter_child_nodes(node):
                if isinstance(child, ast.expr):
                    self.value(child)

    def looks(self, node: ast.AST) -> bool:
        return any(_is_lookup(n) or isinstance(n, ast.Name) and n.id in self.looked
                   for n in ast.walk(node))

    def attempt(self, bodies: List[List[ast.stmt]]) -> None:
        """Bodies that may stop at any statement, or not run: their reads are not certain."""
        before = dict(self.names)
        self.uncertain += 1
        self.branches(bodies)
        self.uncertain -= 1
        self.names = self.merged([before, self.names])

    def branches(self, bodies: List[List[ast.stmt]]) -> None:
        """Bodies of which one runs: after them, only what is the same in all is known. Nothing
        comes after one that returns or raises."""
        before, after = self.names, []
        for body in bodies:
            self.names = dict(before)
            self.block(body)
            if not (body and isinstance(body[-1], (ast.Raise, ast.Return))):
                after.append(self.names)
        self.names = self.merged(after or [before])

    def merged(self, states: List[Dict[str, Value]]) -> Dict[str, Value]:
        first, rest = states[0], states[1:]
        result = dict(first)
        for name in set().union(*states):
            values = [state.get(name) for state in states]
            if all(value == values[0] for value in values):
                result[name] = values[0]
            elif all(isinstance(v, Table) and v.source == values[0].source for v in values):
                # A column that one branch adds may be there.
                result[name] = Table(
                    values[0].source, frozenset().union(*(v.added for v in values)),
                    any(v.open for v in values))
            else:
                result[name] = None
        return result if rest else first

    def change(self, table: Table, names: Iterable[str] = (), open: bool = False) -> Table:
        """The table itself changes, so it does under each of its names."""
        changed = replace(table, added=table.added | frozenset(names), open=table.open or open)
        for name, value in self.names.items():
            if isinstance(value, Table) and value.key == table.key:
                self.names[name] = changed
        return changed

    def assign(self, node: Union[ast.Assign, ast.AnnAssign, ast.AugAssign]) -> None:
        if node.value is None:
            return
        value = self.value(node.value)
        if isinstance(node, ast.AugAssign):
            # df['x'] += 1 reads x first.
            self.value(node.target)
            value = None
        elif value is None and self.is_expression(node.value):
            value = Expression(node.value, dict(self.names))
            if isinstance(node.value, ast.Lambda):
                # is_sale = lambda kind: pl.col('type') == kind
                own = {a.arg for a in ast.walk(node.value.args) if isinstance(a, ast.arg)}
                value = Expression(node.value.body, {
                    n: v for n, v in self.names.items() if n not in own})
        looks = self.looks(node.value) and not isinstance(value, Table)
        for target in node.targets if isinstance(node, ast.Assign) else [node.target]:
            if looks:
                self.looked |= {n.id for n in ast.walk(target) if isinstance(n, ast.Name)}
            if isinstance(target, ast.Subscript):
                # df.loc[df['x'] > 1, 'y'] = 0 reads x.
                self.value(target.slice)
            self.bind(target, value)

    def bind(self, target: ast.expr, value: Value) -> None:
        if isinstance(value, Table) and (
                isinstance(target, (ast.Attribute, ast.Subscript))
                or isinstance(target, ast.Name) and target.id in self.captured):
            # state['orders'] = df: code that isn't followed can change it.
            value = self.change(self.now(value), open=True)
        if isinstance(target, ast.Name):
            self.names[target.id] = value
        elif isinstance(target, (ast.Tuple, ast.List)):
            for element in target.elts:
                self.bind(element, None)
        elif isinstance(target, ast.Starred):
            self.bind(target.value, None)
        elif isinstance(target, (ast.Subscript, ast.Attribute)):
            table = self.names.get(_root(target)[0] or '')
            if not isinstance(table, Table):
                return
            names: List[str] = []
            if isinstance(target, ast.Subscript):
                index = target.slice
                if isinstance(target.value, ast.Name):
                    names = strings(index)
                elif isinstance(index, ast.Tuple) and len(index.elts) == 2:
                    # df.loc[rows, 'x'] = 1
                    names = strings(index.elts[1])
            # df.columns = [...], df[name] = ...: columns that are not in the code.
            self.change(table, names, open=not names)

    def discarded(self, node: ast.expr) -> None:
        """An expression as a statement: a method of a table then changes it in place."""
        self.value(node)
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) \
                and isinstance(node.func.value, ast.Name) and node.func.attr not in KEEP:
            table = self.names.get(node.func.value.id)
            if isinstance(table, Table):
                self.change(table, open=True)

    # Expressions

    def is_expression(self, node: ast.AST) -> bool:
        """Whether the node is made of Polars expressions: it uses pl and no table."""
        held = [self.names.get(n.id) if n.id != 'pl' else 'pl'
                for n in ast.walk(node) if isinstance(n, ast.Name)]
        return (any(h == 'pl' or isinstance(h, Expression) for h in held)
                and not any(isinstance(h, (Table, Grouped)) for h in held)
                and not _is_polars_table(node))

    def value(self, node: Optional[ast.AST]) -> Value:
        """What the expression gives; the reads in it are recorded on the way."""
        if node is None or isinstance(node, (ast.Constant, ast.Lambda)):
            return None
        if isinstance(node, ast.Name):
            return self.names.get(node.id)
        if isinstance(node, ast.NamedExpr):
            value = self.value(node.value)
            self.bind(node.target, value)
            return value
        if isinstance(node, (ast.ListComp, ast.SetComp, ast.GeneratorExp, ast.DictComp)):
            self.value(node.generators[0].iter)
            hidden = {n.id: self.names.pop(n.id, None) for g in node.generators
                      for n in ast.walk(g.target) if isinstance(n, ast.Name)}
            self.where([test for g in node.generators for test in g.ifs], [node])
            self.names.update(hidden)
            return None
        if isinstance(node, ast.IfExp):
            self.where([node.test], [node])
            return None
        if isinstance(node, ast.BoolOp):
            self.value(node.values[0])
            self.where(node.values, [node])
            return None
        if isinstance(node, ast.Subscript):
            return self.subscript(node)
        if isinstance(node, ast.Call):
            return self.call(node)
        self.children(node)
        return None

    def where(self, tests: List[ast.expr], nodes: List[ast.AST]) -> None:
        """The expressions in these nodes, which count only when the tests hold."""
        looks = any(map(self.looks, tests))
        self.uncertain += looks
        for node in nodes:
            self.children(node)
        self.uncertain -= looks

    def children(self, node: ast.AST, holds: bool = True) -> None:
        """The expressions in a node, which can change the tables that it holds."""
        holds = holds and not isinstance(node, NEW)
        for child in ast.iter_child_nodes(node):
            if isinstance(child, (ast.comprehension, ast.keyword)):
                self.children(child)
            elif isinstance(child, ast.expr):
                value = self.value(child)
                if holds and isinstance(value, Table):
                    self.change(self.now(value), open=True)

    def subscript(self, node: ast.Subscript) -> Value:
        table = self.value(node.value)
        self.value(node.slice)
        if not isinstance(table, Table):
            return None
        if isinstance(node.slice, (ast.Constant, ast.List)):
            for name in strings(node.slice):
                self.read(table, name, node.lineno)
        return table.adding(()) if _is_part(node.slice) else None

    def call(self, node: ast.Call) -> Value:
        arguments = [*node.args, *(k.value for k in node.keywords)]
        if isinstance(node.func, ast.Attribute):
            base = self.value(node.func.value)
            if isinstance(base, (Table, Grouped)):
                for argument in arguments:
                    self.value(argument)
                return self.method(self.now(base), node.func.attr, node)
        name = ast.unparse(node.func)
        library = name.split('.')[0] in PURE_MODULES
        values: List[Value] = []
        for argument in arguments:
            if library and isinstance(argument, (ast.List, ast.Tuple)):
                # pl.concat([a, b]) makes another table.
                self.children(argument, holds=False)
                values.append(None)
            else:
                values.append(self.value(argument))
        if name in CONVERSIONS and node.args and isinstance(values[0], Table):
            return values[0].adding((), certain=not node.keywords)
        if name not in PURE and not library:
            for value in values:
                if isinstance(value, Table):
                    self.change(self.now(value), open=True)
        return None

    def now(self, value: Union[Table, Grouped]) -> Union[Table, Grouped]:
        """The table as it is after the call's arguments, which may have changed it."""
        return next((v for v in self.names.values() if isinstance(v, Table)
                     and isinstance(value, Table) and v.key == value.key), value)

    def method(self, base: Union[Table, Grouped], name: str, node: ast.Call) -> Value:
        """What a method of a table gives, after the columns its expressions read."""
        if isinstance(base, Grouped):
            return base.table.adding(*self.made(base.table, node)) if name == 'agg' else None
        if name in KEEP:
            self.made(base, node)
            return base.adding(())
        if name in MAKE:
            return base.adding(*self.made(base, node))
        if name == 'group_by':
            return Grouped(base.adding(*self.made(base, node)))
        if name == 'assign':
            names = [k.arg for k in node.keywords]
            return base.adding([n for n in names if n], certain=None not in names)
        in_place = _is_true(_keyword(node, 'inplace')) or _is_true(_keyword(node, 'in_place'))
        if name == 'reset_index' and _is_true(_keyword(node, 'drop')):
            return None if in_place else base.adding(())
        if name == 'rename':
            mapping = _keyword(node, 'columns') or (node.args[0] if node.args else None)
            names = strings(ast.List(elts=mapping.values)) if isinstance(mapping, ast.Dict) else []
            if in_place:
                self.change(base, names, open=not names)
                return None
            return base.adding(names, certain=bool(names))
        if name in ROW_NUMBERS:
            given = _keyword(node, 'name') or (node.args[0] if node.args else None)
            names = strings(given) if given is not None else [ROW_NUMBERS[name]]
            return base.adding(names, certain=bool(names))
        if in_place or name in CHANGE:
            self.change(base, open=True)
        return None

    def made(self, table: Table, node: ast.Call) -> Tuple[Set[str], bool]:
        """
        Records the columns of the table that the call's expressions read. Returns the names of
        the columns they make, and whether those are all.
        """
        names: Set[str] = set()
        certain = True
        for argument in node.args:
            for element, held in self.elements(argument, self.names):
                given, known = self.expression(table, element, held)
                names |= given
                certain = certain and known
        for keyword in node.keywords:
            # total=... names its column; **columns doesn't.
            self.expression(table, keyword.value, self.names)
            names |= {keyword.arg} if keyword.arg else set()
            certain = certain and keyword.arg is not None
        return names, certain

    def elements(self, node: ast.expr, held: Dict[str, Value]) -> List[Tuple[ast.expr, Dict]]:
        """The expressions of an argument, itself or those of a list, with what the names in
        each hold."""
        if isinstance(node, ast.Starred):
            return self.elements(node.value, held)
        if isinstance(node, (ast.List, ast.Tuple)):
            return [e for element in node.elts for e in self.elements(element, held)]
        if isinstance(node, (ast.ListComp, ast.GeneratorExp)):
            return self.elements(node.elt, held)
        if isinstance(node, ast.Name) and isinstance(held.get(node.id), Expression):
            return self.elements(held[node.id].node, held[node.id].names)
        return [(node, held)]

    def expression(self, table: Table, node: ast.AST,
                   held: Dict[str, Value]) -> Tuple[Set[str], bool]:
        """
        One expression: records the columns it reads. Returns the names it gives, and whether
        its own name is known (one of those, or the one of a column it reads).
        """
        names: Set[str] = set()
        known, renamed = isinstance(node, ast.Constant), False
        pending = [node]
        while pending:
            child = pending.pop()
            if isinstance(child, ast.Lambda):
                continue
            if isinstance(child, ast.Name):
                kept = held.get(child.id)
                if isinstance(kept, Expression):
                    given, sure = self.expression(table, kept.node, kept.names)
                    names |= given
                    known = known or sure
                continue
            if isinstance(child, ast.Call):
                root = _root(child)[0]
                if root is not None and (_is_polars_table(child) or (
                        root != 'pl' and not isinstance(held.get(root), Expression))):
                    # other.select(pl.col('x')) reads another table; value() follows it.
                    continue
                function = child.func
                if isinstance(function, ast.Attribute):
                    of_pl = isinstance(function.value, ast.Name) and function.value.id == 'pl'
                    if of_pl and function.attr == 'col':
                        known = True
                        for column in (c for a in child.args for c in strings(a)):
                            self.read(table, column, child.lineno)
                    elif of_pl and function.attr in ('all', 'exclude'):
                        known = True
                    elif of_pl and function.attr in ('count', 'len') and not child.args:
                        names.add(function.attr)
                        known = True
                    elif function.attr == 'alias':
                        alias = strings(child.args[0]) if child.args else []
                        names.update(alias)
                        known, renamed = known or bool(alias), renamed or not alias
                    elif isinstance(function.value, ast.Attribute) \
                            and function.value.attr in ('name', 'struct') \
                            and function.attr != 'keep':
                        # .name.suffix('_mean'), .struct.unnest()
                        renamed = True
            pending.extend(c for c in ast.iter_child_nodes(child)
                           if isinstance(c, (ast.expr, ast.keyword)))
        return names, known and not renamed

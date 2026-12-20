"""
Whether waiting helps after a database error is patience.unreachable's rule. Code that
decided by the error's class missed MySQL: mysql-connector-python (mage-ml[mysql]) raises a
refused or dropped connection as DatabaseError, not OperationalError, so block runs ran twice
(L-278), the server started without its database (L-286) and runs failed at their start
(L-291). This test fails when new code catches or checks those classes itself.
"""
import ast
import pathlib
import unittest
import warnings

import mage_ai

CLASSES = {'OperationalError', 'InterfaceError', 'DBAPIError', 'DatabaseError',
           'DisconnectionError'}
# Where a class check is the rule itself or is narrowed by an error number.
ALLOWED = {
    'mage_ai/orchestration/db/patience.py': 'the rule',
    'mage_ai/orchestration/db/__init__.py': 'safe_db_query: the classes it always retried, '
                                           'then the rule',
    'mage_ai/server/server.py': 'the start: catches DBAPIError, then the rule',
    'mage_ai/io/mysql.py': 'a user table create: retries 1213 by its number only',
}


def class_names(node):
    if node is None:
        return []
    if isinstance(node, ast.Tuple):
        return [name for element in node.elts for name in class_names(element)]
    if isinstance(node, ast.Attribute):
        return [node.attr]
    if isinstance(node, ast.Name):
        return [node.id]
    return []


def checks(tree):
    for node in ast.walk(tree):
        if isinstance(node, ast.ExceptHandler):
            names = class_names(node.type)
        elif isinstance(node, ast.Call) and getattr(node.func, 'id', None) == 'isinstance' \
                and len(node.args) == 2:
            names = class_names(node.args[1])
        else:
            continue
        found = sorted(set(names) & CLASSES)
        if found:
            yield node.lineno, found


class DatabaseErrorRuleTest(unittest.TestCase):
    def test_database_errors_are_classified_by_the_rule(self):
        root = pathlib.Path(mage_ai.__file__).parent
        found = []
        for path in sorted(root.rglob('*.py')):
            relative = path.relative_to(root.parent).as_posix()
            if '/tests/' in relative or relative.startswith('mage_ai/frontend/') or \
                    relative in ALLOWED:
                continue
            try:
                with warnings.catch_warnings():
                    warnings.simplefilter('ignore', SyntaxWarning)
                    tree = ast.parse(path.read_text(encoding='utf-8'))
            except (SyntaxError, UnicodeDecodeError):
                continue
            found.extend(f'{relative}:{line} {names}' for line, names in checks(tree))
        self.assertEqual(found, [], (
            'Decide whether a database error passes with '
            'mage_ai.orchestration.db.patience.unreachable, not by its class:\n' +
            '\n'.join(found)
        ))

    def test_the_rule_sees_a_class_check(self):
        tree = ast.parse(
            'try:\n    pass\nexcept (ValueError, sqlalchemy.exc.OperationalError):\n    pass\n'
            'isinstance(error, DatabaseError)\n'
        )
        self.assertEqual([names for _, names in checks(tree)],
                         [['OperationalError'], ['DatabaseError']])

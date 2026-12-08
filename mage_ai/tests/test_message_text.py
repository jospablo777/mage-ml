"""
Messages in the Rust sources read as sentences. A string continued over lines without its
trailing backslash keeps the next line's indentation: an error read "the server's binary
              log: the server no longer has that position", and the HTTP source's user agent
had 14 spaces in it (I-1031).
"""
import re
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
FOLDERS = (
    'mage_ai/pipeline_services/service/crates',
    'mage_ai/data_preparation/models/block/rust/sdk',
    'rust/column_atlas/src',
    'rust/mageml_cli/src',
)
# A string literal on one line with a word, eight or more spaces, then a word: code inside a
# string (blocks written by tests) has a newline escape and is left out, and a help line's
# key column ("p         Review ...") a single letter.
GAP = re.compile(r'"((?:[^"\\]|\\.)*?(?:[A-Za-z]{2,}|[,.:;)]) {8,}[\w(](?:[^"\\]|\\.)*)"')


class MessageTextTest(unittest.TestCase):
    def test_no_message_keeps_a_continued_line_s_indentation(self):
        found = []
        for folder in FOLDERS:
            for path in sorted((ROOT / folder).rglob('*.rs')):
                if 'target' in path.parts:
                    continue
                for number, line in enumerate(path.read_text(encoding='utf-8').splitlines(), 1):
                    for match in GAP.finditer(line):
                        if '\\n' not in match.group(1):
                            found.append(f'{path.relative_to(ROOT)}:{number}')
        self.assertEqual(found, [], 'a string continued without its trailing backslash')

    def test_no_python_message_keeps_a_continued_line_s_indentation(self):
        """
        The same in Python: 'already exists. \\<newline>    Please use a different name.'
        read "already exists.                   Please use a different name." (I-1031).
        """
        import ast

        gap = re.compile(r'(?:[A-Za-z]{2,}|[,.:;)]) {8,}[\w(]')
        skipped = {'tests', 'test', 'frontend', 'build', 'node_modules', 'benchmark'}
        found = []
        for folder in ('mage_ai', 'mage_integrations/mage_integrations'):
            for path in sorted((ROOT / folder).rglob('*.py')):
                if skipped & set(path.parts):
                    continue
                try:
                    tree = ast.parse(path.read_text(encoding='utf-8'))
                except SyntaxError:
                    continue
                docstrings = {
                    id(node.body[0].value) for node in ast.walk(tree)
                    if isinstance(node, (ast.Module, ast.ClassDef, ast.FunctionDef,
                                         ast.AsyncFunctionDef))
                    and node.body and isinstance(node.body[0], ast.Expr)
                    and isinstance(node.body[0].value, ast.Constant)
                }
                for node in ast.walk(tree):
                    if (isinstance(node, ast.Constant) and isinstance(node.value, str)
                            and id(node) not in docstrings
                            and '\n' not in node.value
                            # A help text's aligned columns, as in a comment block.
                            and not node.value.startswith('#')
                            and gap.search(node.value)):
                        found.append(f'{path.relative_to(ROOT)}:{node.lineno}')
        self.assertEqual(found, [], 'a string continued with a backslash inside its quotes')

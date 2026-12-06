"""
Every text file the server opens names its encoding (I-873). Without one, Python uses the
locale's: under a Latin-1 locale (LANG=en_US on RHEL-family systems) a run's log lost each
line with a character outside Latin-1, and files the server wrote in one locale read wrong
in another. Block templates are left out: they are the user's code.
"""
import ast
import os
import unittest
from pathlib import Path

import mage_ai

ROOT = Path(mage_ai.__file__).parent
SKIPPED = ('tests', 'data_preparation/templates', 'server/frontend_dist',
           'server/frontend_dist_base_path_template', 'pipeline_services/service')
OPENS = {'open', 'aiofiles.open', 'io.open', 'tempfile.NamedTemporaryFile',
         'tempfile.TemporaryFile', 'tempfile.SpooledTemporaryFile'}
METHODS = {'read_text', 'write_text'}
HANDLERS = {'FileHandler', 'RotatingFileHandler', 'TimedRotatingFileHandler',
            'WatchedFileHandler'}
# The default mode of each call: text, except the temporary files, binary by default.
BINARY_BY_DEFAULT = {'tempfile.NamedTemporaryFile', 'tempfile.TemporaryFile',
                     'tempfile.SpooledTemporaryFile'}


def name_of(node: ast.AST) -> str:
    if isinstance(node, ast.Name):
        return node.id
    if isinstance(node, ast.Attribute):
        inner = name_of(node.value)
        # `super().open(...)` is no file's open.
        return f'{inner}.{node.attr}' if inner else f'?.{node.attr}'
    return ''


def keyword(call: ast.Call, name: str):
    return next((k.value for k in call.keywords if k.arg == name), None)


def missing_encoding(call: ast.Call) -> bool:
    if any(k.arg == 'encoding' or k.arg is None for k in call.keywords):
        return False
    name = name_of(call.func)
    if isinstance(call.func, ast.Attribute) and call.func.attr in METHODS:
        # Path.read_text(encoding) and write_text(data, encoding) by position.
        return len(call.args) < (2 if call.func.attr == 'write_text' else 1)
    if name.split('.')[-1] in HANDLERS:
        return len(call.args) < 3
    if name not in OPENS:
        return False
    if name in BINARY_BY_DEFAULT:
        mode = keyword(call, 'mode') or (call.args[0] if call.args else None)
    else:
        if len(call.args) >= 4:
            return False
        mode = keyword(call, 'mode') or (call.args[1] if len(call.args) > 1 else None)
    if mode is None:
        return name not in BINARY_BY_DEFAULT
    if isinstance(mode, ast.Constant) and isinstance(mode.value, str):
        return 'b' not in mode.value
    # A mode known only at run time: the caller chose it.
    return False


class TextEncodingsTest(unittest.TestCase):
    def test_every_text_open_names_its_encoding(self):
        found = []
        for path in sorted(ROOT.rglob('*.py')):
            relative = path.relative_to(ROOT).as_posix()
            if any(relative.startswith(f'{s}/') for s in SKIPPED):
                continue
            tree = ast.parse(path.read_text(encoding='utf-8'), relative)
            for node in ast.walk(tree):
                if isinstance(node, ast.Call) and missing_encoding(node):
                    found.append(f'{relative}:{node.lineno}')
        self.assertEqual(found, [], 'text opens without encoding=:\n' + '\n'.join(found))

    def test_the_check_sees_each_kind_of_call(self):
        def flagged(code):
            return missing_encoding(ast.parse(code).body[0].value)

        for code in ("open(p)", "open(p, 'w')", "open(p, mode='a')", "aiofiles.open(p, 'r')",
                     "Path(p).read_text()", "p.write_text(t)",
                     "tempfile.NamedTemporaryFile('w')",
                     "logging.handlers.RotatingFileHandler(p, maxBytes=1)"):
            self.assertTrue(flagged(code), code)
        for code in ("open(p, 'rb')", "open(p, encoding='utf-8')", "open(p, mode)",
                     "open(p, **kwargs)", "p.read_text('utf-8')", "p.write_text(t, 'utf-8')",
                     "tempfile.NamedTemporaryFile()", "logging.FileHandler(p, 'a', 'utf-8')",
                     "subprocess.open(p)", "super().open(url)"):
            self.assertFalse(flagged(code), code)


if __name__ == '__main__':
    unittest.main()
    os._exit(0)

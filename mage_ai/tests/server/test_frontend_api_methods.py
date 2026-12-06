"""
Every method the frontend calls on its API object (`api.<resource>.<method>(...)`,
`api.<resource>.<parent>.<method>(...)`) is defined in frontend/api/index.ts. The object is
typed `any`, so TypeScript let `updateAsync` through: the approval panel's Approve and Reject,
Disk use's Clean and the feature store actions threw "updateAsync is not a function" (I-907).
"""
import re
import unittest
from pathlib import Path

FRONTEND = Path(__file__).resolve().parents[2] / 'frontend'
FOLDERS = ('api', 'components', 'context', 'interfaces', 'mana', 'oracle', 'pages', 'utils')
CALL = re.compile(r'\bapi\.[a-z_]+(?:\.[a-z_]+){0,2}\.([a-zA-Z]+)\(')


class FrontendApiMethodsTest(unittest.TestCase):
    def test_each_method_called_is_defined(self):
        source = (FRONTEND / 'api' / 'index.ts').read_text(encoding='utf-8')
        called = {}
        for folder in FOLDERS:
            for path in (FRONTEND / folder).rglob('*.ts*'):
                if 'node_modules' in path.parts:
                    continue
                for method in CALL.findall(path.read_text(encoding='utf-8', errors='ignore')):
                    called.setdefault(method, str(path.relative_to(FRONTEND)))
        self.assertIn('updateAsync', called)
        missing = {
            method: where for method, where in sorted(called.items())
            if not re.search(rf'\b{method}\s*[:=(]', source)
            and not re.search(rf'\.{method}\s*=', source)
        }
        self.assertEqual(missing, {}, 'called on the API object but defined nowhere')

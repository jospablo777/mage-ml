"""
scripts/ci/yarn_install.sh: the frontend's packages install with longer network waits and
three tries. The npm registry stalled for three and a half minutes, yarn's own retries
ended in ESOCKETTIMEDOUT, and a browser test shard failed before any test (run
49916489951).
"""
import os
import re
import stat
import subprocess
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SCRIPT = ROOT / 'scripts' / 'ci' / 'yarn_install.sh'

# A yarn that fails until its count of calls reaches SUCCEED_ON, and records its arguments.
FAKE_YARN = '''#!/bin/sh
count=$(($(cat "$CALLS" 2>/dev/null || echo 0) + 1))
echo "$count" > "$CALLS"
echo "$*" >> "$ARGS"
[ "$count" -ge "$SUCCEED_ON" ]
'''


class YarnInstallTest(unittest.TestCase):
    def run_script(self, succeed_on):
        with tempfile.TemporaryDirectory() as folder:
            yarn = Path(folder) / 'yarn'
            yarn.write_text(FAKE_YARN, encoding='utf-8')
            yarn.chmod(yarn.stat().st_mode | stat.S_IEXEC)
            env = {
                **os.environ,
                'PATH': f'{folder}:{os.environ["PATH"]}',
                'CALLS': f'{folder}/calls',
                'ARGS': f'{folder}/args',
                'SUCCEED_ON': str(succeed_on),
                'YARN_RETRY_SECONDS': '0',
            }
            result = subprocess.run(['bash', str(SCRIPT)], env=env, capture_output=True,
                                    text=True)
            args = Path(env['ARGS']).read_text(encoding='utf-8').splitlines()
        return result, args

    def test_a_failed_install_is_tried_again(self):
        result, args = self.run_script(succeed_on=3)

        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual(len(args), 3)
        self.assertIn('trying again', result.stdout)

    def test_three_failures_fail_the_step(self):
        result, args = self.run_script(succeed_on=4)

        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(len(args), 3)

    def test_the_install_is_frozen_and_waits_longer_on_the_network(self):
        _, args = self.run_script(succeed_on=1)

        self.assertEqual(args, ['install --frozen-lockfile --non-interactive '
                                '--network-timeout 300000'])

    def test_every_workflow_installs_through_the_script(self):
        pattern = re.compile(r'\byarn install\b')
        found = 0
        for path in sorted((ROOT / '.github/workflows').glob('*.yml')):
            text = path.read_text(encoding='utf-8')
            found += text.count('scripts/ci/yarn_install.sh')
            with self.subTest(workflow=path.name):
                self.assertIsNone(pattern.search(text))
        self.assertGreaterEqual(found, 7)

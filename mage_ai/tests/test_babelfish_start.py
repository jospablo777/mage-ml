"""
The integration tests' Babelfish start script (TLS added after the image's first start),
run against stand-ins for the image's programs that follow the image's own sequence: a
setup server, its stop, then the final server with the start script's process id.
"""
import os
import subprocess
import tempfile
import textwrap
import unittest
from pathlib import Path

SCRIPT = (Path(__file__).resolve().parents[2] / 'integration_tests' / 'services'
          / 'babelfish' / 'start-tls.sh')

# The image's /start.sh: the first start runs a setup server (another process), stops
# it, and becomes the final server. A later start only serves.
START = '''
    #!/bin/sh
    DATA="$BABELFISH_DATA"
    if [ ! -f "$DATA/postgresql.conf" ]; then
      : > "$DATA/postgresql.conf"
      sleep 30 &
      echo $! > "$DATA/postmaster.pid"
      echo $! > "$DATA/setup_pid"
      sleep 2
      kill "$(head -n 1 "$DATA/postmaster.pid")"
      rm -f "$DATA/postmaster.pid"
      echo $$ > "$DATA/final_pid"
      echo $$ > "$DATA/postmaster.pid"
      exec sleep 30
    fi
    echo again >> "$DATA/starts"
'''
# pg_ctl -D <data> stop -m fast: stops the server the pid file names, and says which.
PG_CTL = '''
    #!/bin/sh
    pid=$(head -n 1 "$2/postmaster.pid")
    echo "$pid" >> "$2/stopped"
    kill "$pid" 2>/dev/null
    rm -f "$2/postmaster.pid"
'''
# openssl req ... -keyout <key> -out <certificate> ...
OPENSSL = '''
    #!/bin/sh
    while [ $# -gt 0 ]; do
      case "$1" in -keyout|-out) : > "$2";; esac
      shift
    done
'''


class BabelfishStartTest(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory(prefix='mage-babelfish-')
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name)
        self.data = self.root / 'data'
        self.data.mkdir()
        programs = {
            'start.sh': START, 'bin/pg_ctl': PG_CTL, 'bin/openssl': OPENSSL,
            # The setup server answers and has the extension, as the final one does.
            'bin/pg_isready': '#!/bin/sh\nexit 0\n', 'bin/psql': '#!/bin/sh\necho 1\n',
        }
        for name, text in programs.items():
            program = self.root / name
            program.parent.mkdir(exist_ok=True)
            program.write_text(textwrap.dedent(text).lstrip())
            program.chmod(0o755)
        self.env = dict(
            os.environ, BABELFISH_HOME=str(self.root), BABELFISH_DATA=str(self.data),
            BABELFISH_START=str(self.root / 'start.sh'),
            PATH=f"{self.root / 'bin'}{os.pathsep}{os.environ['PATH']}",
        )

    def read(self, name: str) -> str:
        return (self.data / name).read_text().strip()

    def test_the_first_start_stops_the_final_server_only_and_starts_again_with_tls(self):
        result = subprocess.run(['sh', str(SCRIPT)], env=self.env, capture_output=True,
                                text=True, timeout=60)

        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(
            self.read('stopped'), self.read('final_pid'),
            'the setup server is the image script\'s to stop; stopping it here raced with '
            'that stop and left pg_ctl waiting on the final server',
        )
        self.assertNotEqual(self.read('stopped'), self.read('setup_pid'))
        self.assertIn('ssl = on', self.read('postgresql.conf'))
        self.assertEqual(self.read('starts'), 'again', 'the server starts again, with TLS')

    def test_a_later_start_only_serves(self):
        (self.data / 'server.crt').write_text('')
        (self.data / 'postgresql.conf').write_text('')

        result = subprocess.run(['sh', str(SCRIPT)], env=self.env, capture_output=True,
                                text=True, timeout=60)

        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.read('starts'), 'again')
        self.assertFalse((self.data / 'stopped').exists(), 'nothing is stopped')

    def test_a_first_start_that_dies_fails_with_the_reason(self):
        (self.root / 'start.sh').write_text('#!/bin/sh\nexit 3\n')

        result = subprocess.run(['sh', str(SCRIPT)], env=self.env, capture_output=True,
                                text=True, timeout=60)

        self.assertEqual(result.returncode, 1)
        self.assertIn("first start ended before it served", result.stderr)

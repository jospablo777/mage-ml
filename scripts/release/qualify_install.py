#!/usr/bin/env python3
"""
Qualify a set of MageML wheels on this machine: install them with uv into a fresh
environment outside the repository and check the installed application.

    python scripts/release/qualify_install.py WHEEL_DIR --version 0.1.0 --report report.json

Checks, in order, each recorded with its time and output:
1. uv installs mage-ml==VERSION from WHEEL_DIR (maintained packages) and the default index
   (everything else), in a new environment on Python 3.12.
2. mage_ai, polars, pandas, pyarrow and column_atlas_native import, and a native ColumnAtlas
   query reads a Parquet file.
3. mage init creates a project and mage run runs its example pipeline.
4. A block in a Python worker with pandas 2 gets pandas 2 and not MageML's pandas 3. From a
   checkout it always did: only an installation has MageML and its packages in one folder.
5. mage start serves the API and the UI, and stops on SIGTERM.

The exit code is 0 only when every check passes. Uses only the standard library.
"""
from __future__ import annotations

import argparse
import json
import os
import platform
import re
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
import urllib.request
from pathlib import Path

MAINTAINED = (
    'mage-ml', 'mage-integrations', 'mageml-singer-python', 'column-atlas-native',
    'mageml-cli',
)
IMPORT_CHECK = '''
import json, tempfile, os
import mage_ai, pandas, polars, pyarrow, pyarrow.parquet as pq, column_atlas_native
path = os.path.join(tempfile.mkdtemp(), "check.parquet")
pq.write_table(pyarrow.table({"a": [1, 2, None], "b": ["x", "y", "z"]}), path)
rows = column_atlas_native.NativeTable(path).count("{}")
assert rows == 3, rows
print(json.dumps({"pandas": pandas.__version__, "polars": polars.__version__,
                  "pyarrow": pyarrow.__version__, "native_rows": rows}))
'''

WORKER_BLOCK = '''
import mage_ai
import pandas as pd


@data_loader
def load_versions(*args, **kwargs):
    return pd.DataFrame({"pandas": [pd.__version__], "path": [pd.__file__]})


@test
def the_worker_has_its_own_pandas(output, *args) -> None:
    assert output["pandas"].iloc[0].startswith("2."), output.to_dict("records")
'''
WORKER_PIPELINE = '''
name: worker_versions
type: python
uuid: worker_versions
blocks:
- uuid: load_versions
  name: load_versions
  type: data_loader
  language: python
  configuration:
    python_worker: older
  upstream_blocks: []
  downstream_blocks: []
'''
WORKER_PROJECT = '''
[project]
name = "older"
version = "0.1.0"
requires-python = ">=3.12"
dependencies = ["pandas>=2.3,<3", "pyarrow"]
'''


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(('127.0.0.1', 0))
        return sock.getsockname()[1]


class Qualification:
    def __init__(self, wheels: Path, version: str, work: Path, extras: str,
                 python_version: str = '3.12'):
        self.wheels = wheels.resolve()
        self.python_version = python_version
        self.version = version
        self.work = work
        self.extras = extras
        self.checks = []
        self.env = work / 'env'
        bin_dir = 'Scripts' if os.name == 'nt' else 'bin'
        self.python = self.env / bin_dir / 'python'
        self.mage = self.env / bin_dir / 'mage'

    def run(self, name: str, command, timeout: int = 900, cwd: Path = None,
            env: dict = None) -> subprocess.CompletedProcess:
        started = time.monotonic()
        result = subprocess.run(
            [str(c) for c in command], cwd=cwd or self.work, env=env, timeout=timeout,
            capture_output=True, text=True,
        )
        self.checks.append(dict(
            name=name, passed=result.returncode == 0, seconds=round(time.monotonic() - started, 1),
            command=' '.join(str(c) for c in command), returncode=result.returncode,
            output=(result.stdout + result.stderr)[-4000:],
        ))
        if result.returncode != 0:
            raise RuntimeError(f'{name} failed:\n{result.stdout}\n{result.stderr}')
        return result

    def install(self) -> None:
        uv = shutil.which('uv')
        if uv is None:
            raise RuntimeError('uv is required: https://docs.astral.sh/uv/')
        self.run('create environment', [uv, 'venv', '--python', self.python_version, self.env])
        requirement = f'mage-ml{self.extras}=={self.version}'
        # The maintained packages come only from the wheel directory, so a published
        # package with the same name can never stand in for the candidate.
        # uv keeps a wheel it installed by name and version: a candidate built again under the
        # same version installed the earlier build, and the qualification passed or failed
        # on code that was not the candidate's (I-1045).
        refresh = [arg for name in MAINTAINED for arg in ('--refresh-package', name)]
        self.run('install wheels', [
            uv, 'pip', 'install', '--python', self.python, '--find-links', self.wheels,
            *refresh, requirement,
        ], timeout=1800)
        self.check_sources()

    def check_sources(self) -> None:
        """The maintained packages must be the candidate wheels, not another copy."""
        code = (
            'import importlib.metadata as m, json\n'
            f'names = {list(MAINTAINED)!r}\n'
            'found = {d.metadata["Name"]: d.version for d in m.distributions()}\n'
            'print(json.dumps({n: found[n] for n in names if n in found}))'
        )
        versions = json.loads(self.run('maintained versions', [self.python, '-c', code]).stdout)
        wheel_versions = {}
        for wheel in self.wheels.glob('*.whl'):
            name, version = wheel.name.split('-')[:2]
            wheel_versions[name.replace('_', '-')] = version.replace('_', '+')
        wrong = {n: v for n, v in versions.items() if wheel_versions.get(n) not in (None, v)}
        if wrong or 'mage-ml' not in versions:
            raise RuntimeError(f'installed versions differ from the wheels: {versions}')

    def imports(self) -> None:
        self.run('imports and native query', [self.python, '-c', IMPORT_CHECK])

    def front_end(self) -> None:
        """mage runs the Rust front end (mageml-cli): help answers from it."""
        bin_dir = self.mage.parent
        cli = bin_dir / ('mage-cli.exe' if os.name == 'nt' else 'mage-cli')
        self.run('the Rust CLI starts', [cli, '--cli-version'])
        native = self.run('mage help from the Rust CLI', [self.mage, 'help', 'run']).stdout
        python = self.run('mage help from the Python CLI', [self.mage, 'help', 'run'],
                          env=dict(os.environ, MAGE_CLI='python')).stdout
        if native != python or not native.startswith('mage run'):
            raise RuntimeError(f'mage help differs between the CLIs:\n{native}\n{python}')

    def pipeline(self) -> Path:
        self.run('mage init', [self.mage, 'init', 'project'])
        self.run('mage run example_pipeline', [self.mage, 'run', 'project', 'example_pipeline'])
        return self.work / 'project'

    def worker(self, project: Path) -> None:
        folder = project / 'python_workers' / 'older'
        pipeline = project / 'pipelines' / 'worker_versions'
        for path, name, text in ((folder, 'pyproject.toml', WORKER_PROJECT),
                                 (pipeline, 'metadata.yaml', WORKER_PIPELINE),
                                 (project / 'data_loaders', 'load_versions.py', WORKER_BLOCK)):
            path.mkdir(parents=True, exist_ok=True)
            (path / name).write_text(text)
        self.run('lock a worker with pandas 2', ['uv', 'lock', '--directory', folder])
        self.run('prepare the worker', [self.mage, 'workers', 'prepare', '--project', project])
        self.run('a worker has its own packages', [self.mage, 'run', project, 'worker_versions'])

    def server(self) -> None:
        port = free_port()
        log = open(self.work / 'server.log', 'w')
        started = time.monotonic()
        process = subprocess.Popen(
            [str(self.mage), 'start', 'project', '--port', str(port)],
            cwd=self.work, stdout=log, stderr=subprocess.STDOUT,
            env={**os.environ, 'MAGE_COMPILE_ON_START': 'off'},
        )
        base = f'http://127.0.0.1:{port}'
        status = page = None
        script_bytes = 0
        try:
            deadline = time.monotonic() + 300
            while time.monotonic() < deadline:
                if process.poll() is not None:
                    break
                try:
                    with urllib.request.urlopen(f'{base}/api/status', timeout=5) as response:
                        status = response.status
                    with urllib.request.urlopen(f'{base}/', timeout=10) as response:
                        page = response.read().decode('utf-8', 'replace')
                    # The page can answer while each of its scripts is refused (F-37).
                    script = re.search(r'"(/_next/static/[^"]+\.js)"', page)
                    if script:
                        with urllib.request.urlopen(base + script[1], timeout=10) as response:
                            script_bytes = len(response.read())
                    break
                except OSError:
                    time.sleep(2)
        finally:
            process.send_signal(signal.SIGTERM)
            try:
                code = process.wait(timeout=60)
            except subprocess.TimeoutExpired:
                process.kill()
                code = 'killed after 60 s'
            log.close()
        output = (self.work / 'server.log').read_text(errors='replace')[-4000:]
        passed = status == 200 and page is not None and '<html' in page.lower() \
            and script_bytes > 0
        self.checks.append(dict(
            name='mage start serves the API and UI, stops on SIGTERM', passed=passed,
            seconds=round(time.monotonic() - started, 1), status=status,
            ui_served=script_bytes > 0, exit=code, output=output,
        ))
        if not passed:
            raise RuntimeError(f'server check failed (status {status}):\n{output}')


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split('\n\n')[0])
    parser.add_argument('wheels', type=Path)
    parser.add_argument('--version', required=True)
    parser.add_argument('--extras', default='', help='for example [integrations]')
    parser.add_argument('--report', type=Path, required=True)
    parser.add_argument('--keep', action='store_true', help='keep the work directory')
    parser.add_argument('--python', default='3.12', help='the Python to install on (3.12 to 3.14)')
    args = parser.parse_args()
    if not any(args.wheels.glob('mage_ml-*.whl')):
        parser.error(f'no mage_ml wheel in {args.wheels}')
    work = Path(tempfile.mkdtemp(prefix='mageml-qualify-'))
    qualification = Qualification(args.wheels, args.version, work, args.extras, args.python)
    error = None
    try:
        qualification.install()
        qualification.imports()
        qualification.front_end()
        qualification.worker(qualification.pipeline())
        qualification.server()
    except Exception as exc:  # recorded in the report
        error = str(exc)[-4000:]
    report = dict(
        version=args.version, extras=args.extras, python=args.python, passed=error is None,
        error=error,
        platform=dict(system=platform.system(), machine=platform.machine(),
                      release=platform.release(), python=sys.version.split()[0]),
        wheels=sorted(p.name for p in args.wheels.glob('*.whl')),
        checks=qualification.checks,
    )
    args.report.parent.mkdir(parents=True, exist_ok=True)
    args.report.write_text(json.dumps(report, indent=2) + '\n')
    for check in qualification.checks:
        print(f"{'PASS' if check['passed'] else 'FAIL'}  {check['name']} ({check['seconds']} s)")
    if error:
        print(error, file=sys.stderr)
    if not args.keep:
        shutil.rmtree(work, ignore_errors=True)
    return 0 if error is None else 1


if __name__ == '__main__':
    sys.exit(main())

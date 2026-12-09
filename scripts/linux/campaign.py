"""
The Linux campaign (TASKS.md L1, L4, L5), scripted so each release runs it again.

    uv run --no-sync python scripts/linux/campaign.py                 # L1: every suite
    uv run --no-sync python scripts/linux/campaign.py --steps unit,rust
    uv run --no-sync python scripts/linux/campaign.py --steps repeat --repeat 50
    uv run --no-sync python scripts/linux/campaign.py --list

Each step's output goes to its own log in the report folder (campaign-<UTC time>/), and
report.md lists each step with its status, its time and its log. The integration groups are
read from .github/workflows/build_and_test.yml, so the campaign runs what CI runs, with each
group's own services. Nothing is cleaned up between steps but the group's services, which
`make -C integration_tests down` stops.
"""
import argparse
import datetime
import os
import platform
import re
import shutil
import subprocess
import sys
import time
from pathlib import Path
from typing import Dict, List, Optional, Tuple

import yaml

ROOT = Path(__file__).resolve().parents[2]
WORKFLOW = ROOT / '.github' / 'workflows' / 'build_and_test.yml'
ENGINE = ROOT / 'mage_ai' / 'pipeline_services' / 'service'
RUST_PROJECTS = (
    ENGINE,
    ROOT / 'rust' / 'mageml_cli',
    ROOT / 'rust' / 'column_atlas',
    ROOT / 'mage_ai' / 'data_preparation' / 'models' / 'block' / 'rust' / 'sdk',
)
# The browser specs and integration tests that failed now and then in CI, run again and
# again with their logs (L4): the kernel (G1, I-939), R (G2) and the CI flakes (G3).
REPEATED = (
    ('browser', 'tests/kernel_recovery.spec.ts'),
    ('browser', 'tests/realistic_project.spec.ts'),
    ('pytest', 'integration_tests/r'),
)
TOOLS = ('docker', 'uv', 'cargo', 'rustc', 'R', 'rv', 'node', 'git')


def integration_groups() -> List[Dict]:
    """The integration matrix of the workflow: id, name, services, tests, r, warm."""
    workflow = yaml.safe_load(WORKFLOW.read_text())
    return workflow['jobs']['integration']['strategy']['matrix']['include']


def sql_server_pass() -> Tuple[List[str], Dict[str, str], str]:
    """
    CI's SQL group leaves the SQL Server modules Babelfish cannot run out of its tests, then
    runs integration_tests/mssql again on SQL Server: the modules, that step's environment
    and its tests, read from the workflow.
    """
    workflow = yaml.safe_load(WORKFLOW.read_text())
    steps = workflow['jobs']['integration']['steps']
    group = next(s for s in steps if s.get('name') == "Run the group's tests")
    second = next(s for s in steps if s.get('name') == 'Run the SQL Server tests on SQL Server')
    deselected = re.findall(r'--deselect (\S+\.py)', group['run'])
    tests = re.search(r'TESTS="([^"]+)"', second['run']).group(1)
    return deselected, {k: str(v) for k, v in second['env'].items()}, tests


def integration_env() -> Dict[str, str]:
    """The integration job's environment, as CI sets it for every group (GitHub expressions
    left out): without it the parity tests skipped the Python fallback and the Azure tests
    skipped."""
    workflow = yaml.safe_load(WORKFLOW.read_text())
    env = workflow['jobs']['integration'].get('env') or {}
    return {k: str(v) for k, v in env.items() if '${{' not in str(v)}


def release_engine_groups() -> List[str]:
    """The groups CI gives the release engine with every stream connector."""
    workflow = yaml.safe_load(WORKFLOW.read_text())
    step = next(s for s in workflow['jobs']['integration']['steps']
                if s.get('name') == 'Get the engine with its stream connectors')
    return re.findall(r"matrix\.id == '(\w+)'", step['if'])


def release_engine(report: 'Report') -> Optional[Dict[str, str]]:
    """Builds the release engine CI downloads for those groups; its environment, or None."""
    sys.path.insert(0, str(ROOT))
    from integration_tests.exported_services import STREAM_FEATURES

    target = ENGINE / 'target' / 'streams'
    if not report.run('release engine with stream connectors', [
        'cargo', 'build', '--release', '-p', 'mage-service', '--features', STREAM_FEATURES,
    ], cwd=ENGINE, env=dict(CARGO_TARGET_DIR=str(target))):
        return None
    return dict(MAGE_TEST_STREAM_RELEASE='1',
                MAGE_TEST_SERVICE_BINARY=str(target / 'release' / 'mage-service'))


def ibm_mq_client(report: 'Report') -> Optional[str]:
    """The IBM MQ client library, copied from the compose MQ image as CI's fallback does."""
    image = re.search(r'image: (icr\.io/ibm-messaging/mq:\S+)',
                      (ROOT / 'integration_tests' / 'compose.yaml').read_text()).group(1)
    folder = report.folder / 'mqm'
    library = folder / 'lib64' / 'libmqm_r.so'
    if library.exists():
        return str(library)
    folder.mkdir(parents=True, exist_ok=True)
    created = subprocess.run(['docker', 'create', image], capture_output=True, text=True)
    if created.returncode != 0:
        report.note('IBM MQ client', f'not copied: {created.stderr.strip()[:200]}')
        return None
    container = created.stdout.strip()
    try:
        subprocess.run(['docker', 'cp', f'{container}:/opt/mqm/.', str(folder)], check=True,
                       capture_output=True)
    finally:
        subprocess.run(['docker', 'rm', container], capture_output=True)
    return str(library) if library.exists() else None


def has_freetds_odbc() -> bool:
    return shutil.which('odbcinst') is not None and subprocess.run(
        ['odbcinst', '-q', '-d', '-n', 'FreeTDS'], capture_output=True,
    ).returncode == 0


class Report:
    def __init__(self, folder: Path):
        self.folder = folder
        self.rows: List[tuple] = []
        folder.mkdir(parents=True, exist_ok=True)

    def run(self, name: str, command: List[str], cwd: Path = ROOT,
            env: Optional[Dict[str, str]] = None, timeout: Optional[int] = None) -> bool:
        log = self.folder / f'{name.replace(" ", "_").replace("/", "_")}.log'
        started = time.monotonic()
        print(f'… {name}', flush=True)
        with log.open('w') as out:
            out.write(f'$ {" ".join(command)}\n(in {cwd})\n\n')
            out.flush()
            try:
                code = subprocess.run(
                    command, cwd=cwd, stdout=out, stderr=subprocess.STDOUT,
                    env=dict(os.environ, **(env or {})), timeout=timeout,
                ).returncode
            except subprocess.TimeoutExpired:
                code = 'timeout'
        seconds = time.monotonic() - started
        ok = code == 0
        self.rows.append((name, 'passed' if ok else f'failed ({code})', seconds, log.name))
        print(f'{"✔" if ok else "✖"} {name}: {seconds / 60:.1f} min ({log})', flush=True)
        self.write()
        return ok

    def note(self, name: str, status: str):
        self.rows.append((name, status, 0.0, ''))
        self.write()

    def write(self):
        lines = [
            f'# Linux campaign, {self.folder.name}',
            '',
            f'Host: {platform.node()}, {platform.platform()}, {os.cpu_count()} CPUs.',
            '',
            '| Step | Status | Minutes | Log |',
            '| --- | --- | --- | --- |',
        ]
        lines += [f'| {name} | {status} | {seconds / 60:.1f} | {log} |'
                  for name, status, seconds, log in self.rows]
        (self.folder / 'report.md').write_text('\n'.join(lines) + '\n')


# Rust builds of the engine, the Rust blocks and the integration groups take tens of GB; a
# full disk fails a link as `ld: write() failed, errno=28`, which reads as a test failure.
MIN_FREE_GB = 60


def check_tools(report: Report) -> bool:
    free = shutil.disk_usage(ROOT).free / 1e9
    report.note('free disk', f'{free:.0f} GB' + ('' if free >= MIN_FREE_GB else
                                                 f': below {MIN_FREE_GB} GB, builds may fail'))
    missing = [tool for tool in TOOLS if shutil.which(tool) is None]
    for tool in TOOLS:
        report.note(f'tool {tool}', 'missing' if tool in missing else 'found')
    if sys.platform != 'linux':
        report.note('platform', f'{sys.platform}: the campaign is for Linux')
    return not missing


def unit(report: Report):
    report.run('unit tests', [
        sys.executable, '-m', 'pytest', 'mage_ai/tests',
        'mage_integrations/mage_integrations/tests', 'vendor/singer-python/tests', '-q',
        '-n', str(min(8, os.cpu_count() or 4)), '--dist', 'loadfile',
        '--max-worker-restart', '0', '--timeout', '900', '--timeout-method', 'thread',
        '-p', 'no:cacheprovider',
    ])


def rust(report: Report):
    for project in RUST_PROJECTS:
        name = project.relative_to(ROOT).as_posix()
        workspace = ['--workspace'] if project == ENGINE else []
        report.run(f'rust fmt {name}', ['cargo', 'fmt', '--all', '--check'], cwd=project)
        report.run(f'rust clippy {name}', ['cargo', 'clippy', *workspace, '--all-targets',
                                           '--all-features', '--', '-D', 'warnings'],
                   cwd=project)
        report.run(f'rust tests {name}', ['cargo', 'test', *workspace, '--all-features'],
                   cwd=project, env=dict(MAGE_SERVICE_TEST_PYTHON='/usr/bin/python3'))


def integration(report: Report, only: Optional[List[str]] = None):
    make = ['make', '-C', 'integration_tests']
    job_env = integration_env()
    released: Optional[Dict[str, str]] = None
    for group in integration_groups():
        if only and group['id'] not in only:
            continue
        name = f'integration {group["id"]}'
        group_env = dict(job_env, MAGE_TEST_RUST_BUILD_TIMEOUT='3600')
        if group['id'] in release_engine_groups():
            # CI runs these with the release engine; the debug build's 3 GB binary alone
            # passed the source's 80 MB memory bound.
            released = released or release_engine(report)
            group_env.update(released or {})
        if group['id'] == 'streaming':
            library = ibm_mq_client(report)
            if library:
                group_env['MAGE_TEST_MQ_LIBRARY'] = library
        services = group.get('services', '')
        if services and not report.run(f'{name} services', [*make, 'up',
                                                             f'SERVICES={services}']):
            report.run(f'{name} stop', [*make, 'down'])
            continue
        if group.get('r'):
            report.run(f'{name} R environment', [*make, 'r-env'])
        tests = group.get('tests', '')
        if group['id'] == 'soak':
            # CI's own steps for this group: the scheduler soak, plain and with block fusion.
            for target in ('test-soak', 'test-soak-fusion'):
                report.run(f'{name} {target}', [*make, target, f'SERVICES={services}'])
        arguments = '-n 4 --dist loadgroup -v --timeout=1800'
        if group['id'] == 'sql':
            deselected, sql_server_env, sql_server_tests = sql_server_pass()
            arguments += ''.join(f' --deselect {module}' for module in deselected)
        if tests:
            report.run(name, [*make, 'ci-tests', f'TESTS={tests}',
                              f'REPORT=results-{group["id"]}.xml',
                              f'PYTEST_ARGS={arguments}'],
                       env=group_env)
        if group['id'] == 'sql':
            second = '-n 4 --dist loadgroup -v --timeout=900'
            if not has_freetds_odbc():
                # The Python fallback's comparison reads SQL Server through FreeTDS's driver.
                fallback = 'integration_tests/mssql/test_python_fallback.py'
                second += f' --deselect {fallback}'
                report.note(f'{name} {fallback}',
                            'not run: no FreeTDS ODBC driver (sudo apt install tdsodbc '
                            'unixodbc)')
            report.run(f'{name} on SQL Server', [
                *make, 'ci-tests', f'TESTS={sql_server_tests}', 'REPORT=results-sqlserver.xml',
                f'PYTEST_ARGS={second}',
            ], env=dict(group_env, **sql_server_env))
        report.run(f'{name} stop', [*make, 'down'])


def browser_server(port: int, folder: Path) -> subprocess.Popen:
    project = folder / 'project'
    if not project.exists():
        subprocess.run([sys.executable, 'mage_ai/cli/main.py', 'init', str(project)],
                       cwd=ROOT, check=True, capture_output=True)
    env = dict(os.environ, REQUIRE_USER_AUTHENTICATION='1', DISABLE_AUTO_BROWSER_OPEN='1',
               MAGE_DATA_DIR=str(folder / 'data'),
               MAGE_DATABASE_CONNECTION_URL=f'sqlite:///{folder}/mage.db')
    env.pop('ENV', None)
    server = subprocess.Popen(
        [sys.executable, 'mage_ai/cli/main.py', 'start', str(project), '--host', '127.0.0.1',
         '--port', str(port)],
        cwd=ROOT, env=env, stdout=(folder / 'server.log').open('w'), stderr=subprocess.STDOUT,
    )
    for _ in range(90):
        try:
            import urllib.request

            urllib.request.urlopen(f'http://127.0.0.1:{port}/api/status', timeout=2)
            return server
        except Exception:
            time.sleep(2)
    raise RuntimeError(f'the server did not answer on port {port}: {folder}/server.log')


def browser(report: Report, specs: Optional[List[str]] = None, repeat: int = 1,
            name: str = 'browser tests'):
    folder = report.folder / 'browser-server'
    folder.mkdir(exist_ok=True)
    server = browser_server(6897, folder)
    try:
        frontend = ROOT / 'mage_ai' / 'frontend'
        command = ['npx', 'playwright', 'test', *(specs or []), '--config',
                   'playwright.config.ci.ts', '--reporter=line', '--retries', '0',
                   '--workers', '1']
        if repeat > 1:
            command += ['--repeat-each', str(repeat)]
        report.run(name, command, cwd=frontend,
                   env=dict(MAGE_TEST_SERVER_URL='http://127.0.0.1:6897'))
    finally:
        subprocess.run([sys.executable, 'scripts/ci/stop_server.py', str(server.pid)],
                       cwd=ROOT, capture_output=True)


def repeated(report: Report, times: int):
    for kind, target in REPEATED:
        name = f'repeat {target} x{times}'
        if kind == 'browser':
            browser(report, [target], repeat=times, name=name)
        else:
            # Until the first failure, whose log is the one kept.
            env = dict(MAGE_TEST_R_PROJECT_DIR=str(ROOT / 'integration_tests' / 'r_env'))
            for attempt in range(1, times + 1):
                if not report.run(f'{name} ({attempt})', [
                    sys.executable, '-m', 'pytest', target, '-q', '-p', 'no:cacheprovider',
                ], env=env):
                    break


def production(report: Report):
    """L5: two MageML hosts on one PostgreSQL (the scheduler lease and the run claims)."""
    make = ['make', '-C', 'integration_tests']
    if report.run('production postgres', [*make, 'up', 'SERVICES=postgres']):
        report.run('production two hosts', [*make, 'ci-tests',
                                            'TESTS=integration_tests/scheduling',
                                            'REPORT=results-production.xml'])
    report.run('production stop', [*make, 'down'])


STEPS = {
    'unit': unit,
    'rust': rust,
    'integration': integration,
    'browser': browser,
    'production': production,
}


def main():
    parser = argparse.ArgumentParser(description=__doc__.split('\n\n')[0])
    parser.add_argument('--steps', default='unit,rust,integration,browser',
                        help='comma-separated: unit, rust, integration, browser, production, '
                             'repeat (L1 by default).')
    parser.add_argument('--groups', default='',
                        help='integration groups to run (ids, comma-separated); all by default.')
    parser.add_argument('--repeat', type=int, default=20,
                        help='times the flaky ones run for the repeat step.')
    parser.add_argument('--list', action='store_true', help='list the steps and groups.')
    args = parser.parse_args()
    if args.list:
        print('steps: ' + ', '.join([*STEPS, 'repeat']))
        for group in integration_groups():
            print(f'  {group["id"]:<10} {group["name"]}')
        return 0
    folder = ROOT / f'campaign-{datetime.datetime.utcnow():%Y%m%dT%H%M%SZ}'
    report = Report(folder)
    if not check_tools(report):
        print(f'Tools are missing: see {folder / "report.md"}.')
    for step in [s.strip() for s in args.steps.split(',') if s.strip()]:
        if step == 'repeat':
            repeated(report, args.repeat)
        elif step == 'integration':
            integration(report, [g for g in args.groups.split(',') if g] or None)
        elif step in STEPS:
            STEPS[step](report)
        else:
            parser.error(f'no step {step}: {", ".join([*STEPS, "repeat"])}')
    failed = [row for row in report.rows if row[1].startswith('failed')]
    print(f'{len(report.rows)} steps, {len(failed)} failed: {folder / "report.md"}')
    return 1 if failed else 0


if __name__ == '__main__':
    sys.exit(main())

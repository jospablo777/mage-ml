"""
Checks to run before pushing to main: what CI found most often after a push were files
generated from the code and not generated again (API contracts, the CLI command list, the
frontend builds, docs-md), pins and locks left behind, and integration tests of changed code
not run. This runs the fast checks every time and names the integration test folders the
changed files touch.

    uv run --no-sync python scripts/dev/prepush.py            # changes since origin/main
    uv run --no-sync python scripts/dev/prepush.py --base HEAD~3

Exit 1 when a check fails; the folders it names are advice (run them before pushing).
"""
import argparse
import os
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]

# Each guards files generated from the code, or pins that must agree; all run in seconds.
FAST_TESTS = [
    'mage_ai/tests/api/contracts',
    'mage_ai/tests/test_dependency_contracts.py::CliContractTest',
    'mage_ai/tests/test_docs_markdown.py',
    'mage_ai/tests/release/test_package_pins.py',
    'mage_ai/tests/test_integration_service_locks.py',
    'mage_ai/tests/pipeline_services/test_gateway_columns.py',
    'mage_ai/tests/data_integrations/test_singer_runtime.py::ConnectorExtrasTest',
]
FRONTEND_TEST = 'mage_ai/tests/server/test_frontend_builds.py'
# The unit suite skips it outside CI, since it runs pipelines (about 20 seconds).
EXAMPLES_TEST = ('mage_ai/tests/cli/test_cli_reference.py::CliReferenceTest::'
                 'test_the_runnable_examples_run')
CLI_PATHS = ('mage_ai/cli/', 'rust/mageml_cli/')

SPARK_SERVICES = 'spark kafka minio iceberg-rest'

# Changed path prefix -> integration test folders whose tests cover it.
INTEGRATION = [
    ('mage_ai/pipeline_services/service/crates/connector-postgres', ['postgres']),
    ('mage_ai/pipeline_services/service/crates/connector-mysql', ['mysql']),
    ('mage_ai/pipeline_services/service/crates/connector-mssql', ['mssql']),
    ('mage_ai/pipeline_services/service/crates/connector-mongodb', ['mongodb']),
    ('mage_ai/pipeline_services/service/crates/connector-search', ['search']),
    ('mage_ai/pipeline_services/service/crates/connector-dynamodb', ['dynamodb']),
    ('mage_ai/pipeline_services/service/crates/connector-clickhouse', ['clickhouse']),
    ('mage_ai/pipeline_services/service/crates/connector-kafka', ['kafka', 'streaming']),
    ('mage_ai/pipeline_services/service/crates/connector-objectstore', ['s3']),
    ('mage_ai/pipeline_services/service/crates/connector-delta', ['delta']),
    ('mage_ai/pipeline_services/service/crates/connector-iceberg', ['iceberg']),
    ('mage_ai/pipeline_services/service/crates/singer', ['postgres', 'mysql']),
    ('mage_ai/pipeline_services/service/crates/ledger', ['postgres']),
    ('mage_ai/pipeline_services/service/crates/service/src/rollout', ['models']),
    ('mage_ai/pipeline_services/service/crates/service/src/gateway', ['gateway']),
    ('mage_ai/pipeline_services/service/crates/service/src/stream', ['streaming', 'kafka']),
    ('mage_ai/pipeline_services/models.py', ['models']),
    # Spark runs what the exporter writes, and refuses the settings it does not know.
    ('mage_ai/pipeline_services/export', ['postgres', 'streaming', 'spark']),
    ('mage_ai/pipeline_services/spark_stream.py', ['spark']),
    ('mage_ai/pipeline_services/runtime/spark_runner.py', ['spark']),
    ('mage_ai/data_integrations', ['postgres', 'mysql']),
    ('mage_integrations/', ['postgres', 'mysql']),
    ('mage_ai/streaming', ['streaming', 'kafka']),
    # The R package's tests, and the database clients and metadata database code, which
    # named no folder.
    ('mage_ai/data_preparation/models/block/r/', ['r']),
    ('mage_ai/io/clickhouse', ['clickhouse']),
    ('mage_ai/io/postgres', ['postgres']),
    ('mage_ai/io/mysql', ['mysql']),
    ('mage_ai/io/mssql', ['mssql']),
    ('mage_ai/orchestration/db/', ['postgres', 'mysql']),
    ('integration_tests/', []),
]


def changed(base: str) -> list:
    output = subprocess.run(
        ['git', 'diff', '--name-only', f'{base}...HEAD'], cwd=ROOT, capture_output=True,
        text=True, check=True,
    ).stdout.split()
    staged = subprocess.run(['git', 'diff', '--name-only', 'HEAD'], cwd=ROOT,
                            capture_output=True, text=True, check=True).stdout.split()
    return sorted(set(output) | set(staged))


def run(title: str, command: list, **variables: str) -> bool:
    print(f'== {title}', flush=True)
    done = subprocess.run(command, cwd=ROOT, env=dict(os.environ, **variables))
    if done.returncode:
        print(f'FAILED: {title}', flush=True)
    return done.returncode == 0


def folders(paths: list) -> list:
    found = []
    for path in paths:
        for prefix, names in INTEGRATION:
            if path.startswith(prefix):
                if prefix == 'integration_tests/':
                    parts = path.split('/')
                    names = [parts[1]] if len(parts) > 2 else []
                found += [n for n in names if n not in found]
    # Only folders with tests of their own (integration_tests/services holds images).
    return [n for n in found if any((ROOT / 'integration_tests' / n).glob('test_*.py'))]


def main(argv=None) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument('--base', default='origin/main')
    args = parser.parse_args(argv)
    paths = changed(args.base)
    print(f'{len(paths)} changed file(s) since {args.base}')
    ok = True
    python = [p for p in paths if p.endswith('.py') and (ROOT / p).exists()]
    if python:
        # --force-exclude: files named on the command line still follow pyproject's
        # exclude list (migrations, templates), as the pre-commit hook does.
        ok &= run('ruff', ['uv', 'run', '--no-sync', 'ruff', 'check', '--force-exclude', *python])
    if any(p.endswith('.rs') for p in paths):
        ok &= run('cargo fmt', ['cargo', 'fmt', '--all', '--check',
                                '--manifest-path',
                                'mage_ai/pipeline_services/service/Cargo.toml'])
    if any(p.startswith('docs/') for p in paths):
        ok &= docs_links()
    ok &= published_unchanged()
    tests = list(FAST_TESTS)
    if any(p.startswith('mage_ai/frontend/') for p in paths):
        tests.append(FRONTEND_TEST)
    ok &= run('generated files, pins and locks',
              [sys.executable, '-m', 'pytest', '-q', '-p', 'no:cacheprovider',
               '-p', 'no:warnings', *tests])
    if any(p.startswith(CLI_PATHS) for p in paths):
        ok &= run('the CLI examples run',
                  [sys.executable, '-m', 'pytest', '-q', '-p', 'no:cacheprovider',
                   '-p', 'no:warnings', EXAMPLES_TEST], MAGE_TEST_CLI_EXAMPLES='1')
    names = folders(paths)
    if names:
        print('Integration tests the changes touch (run before pushing; SERVICES left empty '
              'starts every service, more than the machine has room for):')
        for name in names:
            if name == 'spark':
                # Its tests need pyspark, which only this target adds.
                print(f'  make -C integration_tests test-spark SERVICES="{SPARK_SERVICES}"')
                continue
            print(f'  make -C integration_tests test SERVICES="{services_of(name)}" '
                  f'TESTS=integration_tests/{name}')
    print('OK' if ok else 'Some checks failed.')
    return 0 if ok else 1


def published_unchanged() -> bool:
    """
    The Packaging job's check: a package published under its current version must not have
    changed since, or its version must be bumped. Its failure came after a push (I-960).
    """
    import tempfile
    import urllib.request

    url = 'https://jospablo777.github.io/mage-ml/release-manifest.json'
    with tempfile.TemporaryDirectory() as folder:
        manifest = Path(folder) / 'previous-manifest.json'
        try:
            with urllib.request.urlopen(url, timeout=20) as response:
                manifest.write_bytes(response.read())
        except Exception as error:
            print(f'== published packages unchanged: skipped ({error})')
            return True
        return run('published packages unchanged',
                   [sys.executable, 'scripts/release/unchanged_sources.py', str(manifest)])


def docs_links() -> bool:
    """
    The Docs workflow's link check, at the version it pins: a relative link that the docs
    site does not resolve (imports.md for /development/imports) failed CI after a push.
    """
    import shutil

    workflow = (ROOT / '.github' / 'workflows' / 'docs.yml').read_text()
    found = re.search(r'mint@([0-9][0-9.]*)', workflow)
    if not found or not shutil.which('npx'):
        print('== docs links: skipped (no npx, or no mint version in docs.yml)')
        return True
    print('== docs links', flush=True)
    done = subprocess.run(['npx', '--yes', f'mint@{found.group(1)}', 'broken-links'],
                          cwd=ROOT / 'docs', capture_output=True, text=True)
    lines = [line for line in done.stdout.splitlines() if 'checking for broken links' not in line]
    if done.returncode:
        print('\n'.join(lines[-20:]))
        print('FAILED: docs links', flush=True)
    return done.returncode == 0


def services_of(folder: str) -> str:
    """The compose services a test folder needs: the service of the same name, or else the
    services of the CI group that runs the folder (it printed `?` there), then each service
    whose settings fixture (`postgres_settings`) its tests take, and toxiproxy for its
    network cuts. `?` only when none names it."""
    import yaml

    compose = (ROOT / 'integration_tests' / 'compose.yaml').read_text(encoding='utf-8')
    names = set(re.findall(r'^  ([a-z0-9][a-z0-9_-]*):\s*$', compose, re.MULTILINE))
    wanted = []
    if folder.replace('_', '-') in names:
        wanted.append(folder.replace('_', '-'))
    else:
        workflow = yaml.safe_load(
            (ROOT / '.github' / 'workflows' / 'build_and_test.yml').read_text(encoding='utf-8'))
        for job in (workflow.get('jobs') or {}).values():
            for group in (((job or {}).get('strategy') or {}).get('matrix') or {}).get(
                    'include') or []:
                if f'integration_tests/{folder}' in str(group.get('tests') or '').split():
                    wanted += [n for n in str(group.get('services') or '').split()
                               if n not in wanted]
        # A group runs many folders: keep the services this folder's tests name.
        code = ' '.join(
            path.read_text(encoding='utf-8', errors='replace').lower()
            for path in (ROOT / 'integration_tests' / folder).rglob('*.py')
        )
        # The Iceberg tests name their catalog's address, not its service (iceberg-rest).
        named = [n for n in wanted
                 if n.replace('-', '_') in code or n in code or folder in n.split('-')]
        wanted = named or wanted or ['?']
    # A folder named for one service whose tests use another's database (a ClickHouse
    # source syncing into PostgreSQL) skipped those tests without it.
    code = ' '.join(
        path.read_text(encoding='utf-8', errors='replace')
        for path in (ROOT / 'integration_tests' / folder).rglob('*.py')
    )
    wanted += [n for n in sorted(names - set(wanted))
               if re.search(rf'\b{re.escape(n.replace("-", "_"))}_settings\b', code)]
    if wanted[1:] and wanted[0] == '?':
        wanted.remove('?')
    if (ROOT / 'integration_tests' / folder / 'test_network_cut.py').exists() and \
            'toxiproxy' not in wanted:
        wanted.append('toxiproxy')
    return ' '.join(wanted)


if __name__ == '__main__':
    sys.exit(main())

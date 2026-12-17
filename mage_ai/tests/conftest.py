import os
import re
import shutil
import tempfile
import time
from pathlib import Path

import freezegun
import pytest

# One test run per checkout at a time: two runs share the per-worker test databases, secrets
# folders and test projects, and the second one's start removed the first one's databases
# under it ("disk I/O error"). The run's main process holds the lock until it exits; its
# pytest-xdist workers do not take it.
if not os.getenv('PYTEST_XDIST_WORKER'):
    try:
        import fcntl
    except ImportError:  # Windows
        fcntl = None
    if fcntl is not None:
        import hashlib

        _lock_path = os.path.join(
            tempfile.gettempdir(),
            f'mage-tests-{hashlib.sha256(os.getcwd().encode()).hexdigest()[:16]}.lock',
        )
        _run_lock = open(_lock_path, 'w')
        try:
            fcntl.flock(_run_lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise pytest.UsageError(
                f'Another test run is using this checkout ({os.getcwd()}); its test databases '
                'would be removed under it. Wait for it to end.'
            ) from None

# This process's test database as an interrupted run left it: its tables without the
# migrations' record failed every later setUpClass with "table ... already exists". Removed
# before anything imports mage_ai's database (TEST_DB in mage_ai/orchestration/db names it
# the same way), which would otherwise hold it open.
_TEST_DB = f"test{os.getenv('PYTEST_XDIST_WORKER', '')}.db"
for _name in (_TEST_DB, f'{_TEST_DB}-journal', f'{_TEST_DB}-wal', f'{_TEST_DB}-shm'):
    if os.path.isfile(_name):
        os.remove(_name)

os.environ['ENV'] = 'test_mage'
# The data folder is the working directory in tests: without a key here, the first signed
# cookie would keep one in ./secrets (I-1088); test_jwt_secret unsets it to test that.
os.environ.setdefault('JWT_SECRET', 'mage-tests')

# A worker that hung or crashed near the end of a CI run left nothing to read (I-592):
# xdist does not pass a worker's stderr on, so neither pytest-timeout's stacks nor
# PYTHONFAULTHANDLER's reached the log. With MAGE_TEST_TRACE_DIR, each process keeps a file
# there naming the test it runs, with every thread's stack when a test passes
# MAGE_TEST_HANG_SECONDS (before pytest-timeout ends the worker) or the process crashes.
# Before the stacks, the machine's processes: a test waiting on a child (cargo blocked on
# its build directory's lock, I-754) shows what the child waits for.
if os.getenv('MAGE_TEST_TRACE_DIR'):
    import faulthandler
    import subprocess
    import threading

    os.makedirs(os.environ['MAGE_TEST_TRACE_DIR'], exist_ok=True)
    _trace = open(os.path.join(
        os.environ['MAGE_TEST_TRACE_DIR'], f"{os.getenv('PYTEST_XDIST_WORKER') or 'main'}.txt",
    ), 'w')
    faulthandler.enable(file=_trace, all_threads=True)
    _hang_seconds = float(os.getenv('MAGE_TEST_HANG_SECONDS') or 840)

    def _write_processes():
        try:
            listed = subprocess.run(
                ['ps', '-eo', 'pid,ppid,etime,args'], capture_output=True, text=True,
                timeout=10,
            ).stdout
        except (OSError, subprocess.SubprocessError) as error:
            listed = f'ps failed: {error}\n'
        _trace.write(f'processes at {_hang_seconds - 5:.0f} s:\n{listed}\n')
        _trace.flush()

    @pytest.fixture(autouse=True)
    def _trace_current_test(request):
        _trace.seek(0)
        _trace.truncate()
        _trace.write(f'running {request.node.nodeid}\n')
        _trace.flush()
        # The processes first, then (5 s later, so the two do not mix) the stacks.
        processes = threading.Timer(max(_hang_seconds - 5, 0), _write_processes)
        processes.daemon = True
        processes.start()
        faulthandler.dump_traceback_later(_hang_seconds, file=_trace)
        yield
        faulthandler.cancel_dump_traceback_later()
        processes.cancel()

# kubernetes 37 imports its models when an attribute of kubernetes.client is first read,
# and freezegun reads every module's attributes when it starts: the models were built with
# freezegun's datetime, pydantic refused it, and the clock stayed frozen for every later
# test (I-553). freezegun leaves the modules it ignores as they are.
freezegun.configure(extend_ignore_list=['kubernetes'])

# pandas imported for the first time while a test froze time built its NaT type on
# freezegun's datetime, and the next garbage collection recursed in its traversal until the
# worker segfaulted: a test that ran alone crashed, and in a full run it depended on which
# file ran first in the worker. pandas is imported before any test freezes time.
import pandas  # noqa: E402,F401

# With no tracking URI, MLflow writes sqlite:///mlflow.db in the working directory, the
# checkout in a test run. Tests that need MLflow point it at their own store and come back
# to this one, so a reset or a block that runs after its test ends writes here instead.
# With pytest-xdist the workers inherit the store the main process set, and each one makes
# its own: the tests check that MLflow wrote in this process's folder.
MLFLOW_FOLDER = tempfile.mkdtemp(prefix='mage-test-mlflow-')
if os.environ.get('MLFLOW_TRACKING_URI') == os.environ.get('MAGE_TEST_MLFLOW_TRACKING_URI'):
    os.environ.pop('MLFLOW_TRACKING_URI', None)
if 'MLFLOW_TRACKING_URI' not in os.environ:
    os.environ['MLFLOW_TRACKING_URI'] = f'sqlite:///{MLFLOW_FOLDER}/mlflow.db'
    os.environ['MAGE_TEST_MLFLOW_TRACKING_URI'] = os.environ['MLFLOW_TRACKING_URI']

# What a test run itself keeps in the working directory: the test database (test.db, or
# test<worker>.db with xdist), pytest's and coverage's own files, and the folder view
# settings macOS Finder writes.
_RUN_FILES = re.compile(
    r'^(test(gw\d+)?\.db(-journal|-wal|-shm)?|\.pytest_cache|\.coverage.*|\.DS_Store)$'
)
_entries_at_start = set()


def _parent_watchers() -> int:
    import threading

    return sum(thread.name == 'exit-with-parent' for thread in threading.enumerate())


@pytest.hookimpl(hookwrapper=True)
def pytest_runtest_call(item):
    """
    Fails a test that started a parent watcher (shared/processes.exit_with_parent) in the
    test process: meant for child processes, it stayed for the rest of the run and would
    end the whole worker once its parent went (I-1023).
    """
    before = _parent_watchers()
    outcome = yield
    if outcome.excinfo is None and _parent_watchers() > before:
        raise AssertionError(
            'The test started exit_with_parent in the test process; patch it out.'
        )


def remove_rust_blocks_built_since(target: Path, since: float) -> int:
    """
    Removes the Rust blocks built into the shared target directory since a time: the block
    binaries, their dependency files, compiled crates and fingerprints, all named block_*.
    The compiled dependencies stay, for the next run. Each test names its pipeline anew, so
    each run built new blocks of about 90 MB each, and nothing removed them. A block of
    another project built during the run is removed too; it builds again when it next runs.
    """
    removed = 0
    release = Path(target) / 'release'
    for folder in (release, release / 'deps', release / '.fingerprint', release / 'build'):
        try:
            entries = list(os.scandir(folder))
        except FileNotFoundError:
            continue
        for entry in entries:
            if not entry.name.startswith('block_'):
                continue
            try:
                if entry.stat(follow_symlinks=False).st_mtime < since:
                    continue
                if entry.is_dir(follow_symlinks=False):
                    shutil.rmtree(entry.path, ignore_errors=True)
                else:
                    os.remove(entry.path)
                removed += 1
            except FileNotFoundError:
                pass
    return removed


_session_started = time.time()


def pytest_sessionstart(session):
    global _session_started
    _session_started = time.time() - 1
    _entries_at_start.update(os.listdir())


def pytest_sessionfinish(session, exitstatus):
    """
    Fails a run whose tests left files in the working directory, the checkout in a test
    run: block files, MLflow stores and logs were left there.
    """
    report = session.config.getoption('xmlpath', None)
    left = sorted(
        name for name in set(os.listdir()) - _entries_at_start
        if not _RUN_FILES.match(name)
        and not (report and os.path.abspath(name) == os.path.abspath(report))
    )
    if left:
        reporter = session.config.pluginmanager.get_plugin('terminalreporter')
        if reporter is not None:
            reporter.ensure_newline()
            reporter.write_line(
                f'Tests left files in the working directory {os.getcwd()}: {", ".join(left)}',
                red=True,
            )
        session.exitstatus = pytest.ExitCode.TESTS_FAILED
    shutil.rmtree(MLFLOW_FOLDER, ignore_errors=True)
    # Once, in the main process, after pytest-xdist's workers have ended.
    if not hasattr(session.config, 'workerinput'):
        from mage_ai.data_preparation.models.block.rust import workspace

        remove_rust_blocks_built_since(workspace.target_dir(), _session_started)

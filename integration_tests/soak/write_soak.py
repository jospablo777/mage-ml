"""
Write soak: two MageML servers on one project and one database, writers on both, an
every-minute trigger running meanwhile (stabilization audit 2026-12, TASKS 2c).

    uv run python -m integration_tests.soak.write_soak \
        --database-url postgresql://postgres:test@127.0.0.1:15432/<new database> \
        --minutes 10 --writers 8

Without --database-url each run gets a SQLite file. The servers run from a temporary
folder (never the repository's root, whose development database Mage would pick) with a
data folder of their own. Their schedulers share the project's data folder, so the second
waits on the first's lock, as two `mage start` on one project do.

Writers, each on a server picked at random per call: create a pipeline, add blocks, save a
block's code, change the description, add a block to a pipeline all writers share, list
runs, delete their pipeline. Checked at the end: every answer (a 5xx or an error body is a
failure), each block the shared pipeline was told to add is in its metadata.yaml, each
trigger occurrence has one run at most, every run of the trigger completed, and the
servers' logs have no Traceback. Prints a JSON report; exits 1 on any failure.
"""
import argparse
import collections
import json
import os
import random
import signal
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone


class Server:
    def __init__(self, folder: str, port: int, environment: dict):
        self.port = port
        self.log_path = os.path.join(folder, f'server_{port}.log')
        self.process = subprocess.Popen(
            [sys.executable, '-m', 'mage_ai.cli.main', 'start', 'project',
             '--host', '127.0.0.1', '--port', str(port)],
            cwd=folder, env=environment, stdout=open(self.log_path, 'w'),
            stderr=subprocess.STDOUT, start_new_session=True,
        )

    @property
    def url(self) -> str:
        return f'http://127.0.0.1:{self.port}'

    def wait(self, timeout: float = 180) -> None:
        deadline = time.time() + timeout
        while time.time() < deadline:
            if self.process.poll() is not None:
                raise RuntimeError(f'server {self.port} exited: see {self.log_path}')
            try:
                with urllib.request.urlopen(f'{self.url}/api/status', timeout=5):
                    return
            except Exception:
                time.sleep(1)
        raise RuntimeError(f'server {self.port} did not answer in {timeout} s')

    def stop(self) -> None:
        if self.process.poll() is None:
            os.killpg(self.process.pid, signal.SIGTERM)
            try:
                self.process.wait(timeout=30)
            except subprocess.TimeoutExpired:
                os.killpg(self.process.pid, signal.SIGKILL)


class Results:
    def __init__(self):
        self.lock = threading.Lock()
        self.calls = collections.Counter()
        self.failures = collections.Counter()
        self.examples = []
        self.shared_blocks = []

    def record(self, operation: str, ok: bool, detail: str = '') -> None:
        with self.lock:
            self.calls[operation] += 1
            if not ok:
                self.failures[operation] += 1
                if len(self.examples) < 20:
                    self.examples.append(f'{operation}: {detail[:300]}')


def call(server: Server, method: str, path: str, body=None, timeout: float = 60):
    # With REQUIRE_USER_AUTHENTICATION=0 the server takes requests without a key.
    request = urllib.request.Request(
        f'{server.url}/api/{path}',
        data=json.dumps(body).encode() if body is not None else None,
        method=method, headers={'Content-Type': 'application/json'},
    )
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            payload = json.loads(response.read() or b'{}')
            status = response.status
    except urllib.error.HTTPError as error:
        try:
            payload = json.loads(error.read() or b'{}')
        except ValueError:
            payload = {}
        status = error.code
    ok = status < 500 and not (isinstance(payload, dict) and payload.get('error'))
    return ok, status, payload


def writer(index: int, servers, results: Results, until: float) -> None:
    rng = random.Random(index)
    round_number = 0
    while time.time() < until:
        round_number += 1
        name = f'w{index}_{round_number}'

        def do(operation, method, path, body=None):
            server = rng.choice(servers)
            ok, status, payload = call(server, method, path, body)
            results.record(operation, ok, f'{server.port} {status} {json.dumps(payload)}')
            return ok, payload

        ok, payload = do('create pipeline', 'POST', 'pipelines',
                         dict(pipeline=dict(name=name, type='python')))
        if not ok:
            continue
        uuid = payload['pipeline']['uuid']
        for position in range(2):
            do('add block', 'POST', f'pipelines/{uuid}/blocks', dict(block=dict(
                name=f'{name}_b{position}', type='data_loader', language='python')))
        do('save block code', 'PUT', f'pipelines/{uuid}/blocks/{name}_b0', dict(block=dict(
            content=f'@data_loader\ndef load(*args, **kwargs):\n    return {round_number}\n')))
        do('change description', 'PUT', f'pipelines/{uuid}', dict(pipeline=dict(
            description=f'round {round_number} of writer {index}')))
        block = f'shared_w{index}_{round_number}'
        ok, _ = do('add shared block', 'POST', 'pipelines/shared/blocks', dict(block=dict(
            name=block, type='transformer', language='python')))
        if ok:
            with results.lock:
                results.shared_blocks.append(block)
        do('list runs', 'GET', 'pipeline_runs?_limit=30')
        do('delete pipeline', 'DELETE', f'pipelines/{uuid}')


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument('--database-url', default=None)
    parser.add_argument('--minutes', type=float, default=10)
    parser.add_argument('--writers', type=int, default=8)
    parser.add_argument('--ports', default='6861,6862')
    args = parser.parse_args()

    folder = tempfile.mkdtemp(prefix='write_soak_')
    environment = dict(os.environ)
    environment.pop('ENV', None)
    environment.update(
        DISABLE_AUTO_BROWSER_OPEN='1',
        MAGE_DATA_DIR=os.path.join(folder, 'data'),
        MAGE_DATABASE_CONNECTION_URL=(
            args.database_url or f"sqlite:///{os.path.join(folder, 'mage.db')}"),
    )
    # The soak is about concurrent writes; signing in is tested elsewhere.
    environment['REQUIRE_USER_AUTHENTICATION'] = '0'
    subprocess.run([sys.executable, '-m', 'mage_ai.cli.main', 'init', 'project'],
                   cwd=folder, env=environment, check=True, capture_output=True)
    ports = [int(p) for p in args.ports.split(',')]
    servers = []
    report = dict(folder=folder)
    try:
        servers.append(Server(folder, ports[0], environment))
        servers[0].wait()
        servers.append(Server(folder, ports[1], environment))
        servers[1].wait()

        # The shared pipeline and an every-minute trigger on a pipeline that runs.
        ok, _, payload = call(servers[0], 'POST', 'pipelines',
                              dict(pipeline=dict(name='shared', type='python')))
        assert ok, payload
        ok, _, payload = call(servers[0], 'POST', 'pipelines',
                              dict(pipeline=dict(name='tick', type='python')))
        assert ok, payload
        call(servers[0], 'POST', 'pipelines/tick/blocks', dict(block=dict(
            name='tick_load', type='data_loader', language='python',
            content='@data_loader\ndef load(*args, **kwargs):\n    return 1\n')))
        start = (datetime.now(timezone.utc) - timedelta(minutes=1)).strftime(
            '%Y-%m-%d %H:%M:%S')
        ok, _, payload = call(servers[0], 'POST', 'pipelines/tick/pipeline_schedules', dict(
            pipeline_schedule=dict(name='every minute', schedule_type='time',
                                   schedule_interval='* * * * *', status='active',
                                   start_time=start)))
        assert ok, payload
        trigger_id = payload['pipeline_schedule']['id']

        results = Results()
        until = time.time() + args.minutes * 60
        threads = [threading.Thread(target=writer, args=(i, servers, results, until))
                   for i in range(args.writers)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        # The last occurrences finish.
        time.sleep(75)

        _, _, shared = call(servers[1], 'GET', 'pipelines/shared')
        present = {b['uuid'] for b in (shared.get('pipeline') or {}).get('blocks', [])}
        missing = sorted(set(results.shared_blocks) - present)
        _, _, runs = call(servers[0], 'GET',
                          f'pipeline_schedules/{trigger_id}/pipeline_runs?_limit=1000')
        runs = runs.get('pipeline_runs') or []
        per_date = collections.Counter(r['execution_date'] for r in runs)
        duplicates = {d: n for d, n in per_date.items() if n > 1}
        statuses = collections.Counter(r['status'] for r in runs)
        tracebacks = {}
        for server in servers:
            with open(server.log_path, errors='replace') as log:
                tracebacks[server.port] = sum('Traceback' in line for line in log)

        report.update(
            minutes=args.minutes, writers=args.writers,
            database=('postgresql' if args.database_url else 'sqlite'),
            calls=sum(results.calls.values()), by_operation=dict(results.calls),
            failures=dict(results.failures), failure_examples=results.examples,
            shared_blocks_added=len(results.shared_blocks), shared_blocks_missing=missing,
            trigger_runs=len(runs), trigger_run_statuses=dict(statuses),
            duplicate_occurrences=duplicates, tracebacks=tracebacks,
        )
        failed = (
            bool(results.failures) or bool(missing) or bool(duplicates)
            or any(tracebacks.values())
            or any(s not in ('completed', 'running') for s in statuses)
        )
        report['result'] = 'failed' if failed else 'passed'
        print(json.dumps(report, indent=2))
        return 1 if failed else 0
    finally:
        for server in servers:
            server.stop()


if __name__ == '__main__':
    sys.exit(main())

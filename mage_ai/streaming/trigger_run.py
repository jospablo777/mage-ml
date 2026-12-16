"""
A triggered streaming pipeline run on the local engine (R3 step 1): the pipeline exported
as a service into .mage/triggers/<pipeline>/<slot>/box, `mage-service serve` supervised by
the run, its log lines in the run's log. Positions stay in the slot's data folder across
runs; sources that keep them on the server (Kafka consumer groups, NATS durable consumers,
PostgreSQL slots, queues) continue where a Python run stopped.

Each run holds a slot (0, 1, ...) by a lock the system releases when its process ends: the
runs `executor_count` starts at once each get their own box and data, and a run that
follows a stopped one takes its slot and positions back.

The engine follows the process that started it (MAGE_SERVICE_PARENT_PID): when the
scheduler stops the run by killing its process, the engine stops as on SIGTERM.

The editor's "Execute pipeline" runs the same way with development positions (sources read
with positions of their own, mage_ai/streaming/development.py), from
.mage/dev-exec/<pipeline>/<slot>/: what runs in the editor is what a trigger runs.

MAGE_STREAM_RUNTIME: auto (default: the engine, or Python when the pipeline has something
the engine does not run, with the reason in the log), engine (never Python), python.
"""
import fcntl
import os
import secrets
import subprocess
from dataclasses import dataclass, field
from pathlib import Path
from typing import IO, Callable, Dict, List, Optional

TRIGGER_DIR = Path('.mage') / 'triggers'
DEVELOPMENT_DIR = Path('.mage') / 'dev-exec'
RUNTIMES = ('auto', 'engine', 'python')
MAX_SLOTS = 64


@dataclass
class Prepared:
    command: List[str]
    env: Dict[str, str]
    # The slot's lock, held while the engine runs.
    lock: Optional[IO] = None
    # What a development run reads differently (its positions).
    notes: List[str] = field(default_factory=list)


class EngineUnavailable(RuntimeError):
    """The engine cannot run this pipeline; `problems` says why."""

    def __init__(self, problems: List[str]):
        super().__init__('\n'.join(problems))
        self.problems = problems


class MissingVariables(RuntimeError):
    """
    Environment variables the blocks' settings read are not set. No runtime can run the
    pipeline without them, so the run fails naming them; it fell back to Python, which read
    them as None and failed elsewhere (NoBrokersAvailable for a Kafka bootstrap) (I-1073).
    Retries can't set them, so the run fails at once.
    """

    retryable = False


def require_variables(box: Path, env: Dict[str, str]) -> None:
    """Raises MissingVariables naming the variables the build needs that `env` lacks."""
    from mage_ai.pipeline_services import local_run

    missing = local_run._missing(box, env)
    if missing:
        raise MissingVariables(
            "Environment variables the pipeline's blocks need are not set: "
            f"{', '.join(missing)}. Set them where the run happens: the server's environment "
            'for triggers and the editor, the shell for mage run.'
        )


def runtime() -> str:
    value = (os.getenv('MAGE_STREAM_RUNTIME') or 'auto').strip().lower()
    if value not in RUNTIMES:
        raise ValueError(
            f'MAGE_STREAM_RUNTIME is {value!r}; it takes one of {", ".join(RUNTIMES)}.'
        )
    return value


def _free_port() -> int:
    import socket

    with socket.socket() as sock:
        sock.bind(('127.0.0.1', 0))
        return sock.getsockname()[1]


def take_slot(base: Path):
    """The first slot folder no running run holds, and its lock."""
    for slot in range(MAX_SLOTS):
        folder = base / str(slot)
        folder.mkdir(parents=True, exist_ok=True)
        lock = open(folder / 'lock', 'a', encoding='utf-8')
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            lock.close()
            continue
        return folder, lock
    raise EngineUnavailable([f'{MAX_SLOTS} runs of this pipeline already run on the engine.'])


def _first_engine(binaries, env):
    """
    The first engine that validates the box: a build without one of the pipeline's
    connectors refused it only when the stream started (I-693). EngineUnavailable with each
    engine's reason when none does.
    """
    from mage_ai.pipeline_services import local_run

    problems = []
    for binary in binaries:
        try:
            local_run._validate(binary, env)
            return binary
        except local_run.LocalRunError as error:
            problems.append(str(error))
    raise EngineUnavailable(problems)


def prepare(
    repo_path: str,
    pipeline_uuid: str,
    development: bool = False,
    development_user: Optional[str] = None,
    variables: Optional[Dict] = None,
) -> Prepared:
    """
    The engine's command and environment for the pipeline, or EngineUnavailable. A
    development run reads with development positions. `variables` are the run's, which the
    blocks' settings read.
    """
    import json

    from mage_ai.pipeline_services import definitions, engine, export, local_run
    from mage_ai.streaming.dev_run import project_secrets
    from mage_ai.streaming.development import for_development_manifest

    try:
        binaries = engine.engine_paths()
    except engine.EngineNotFound as error:
        raise EngineUnavailable([str(error)]) from None
    try:
        captured = export.capture(repo_path, [pipeline_uuid], name=f'trigger-{pipeline_uuid}',
                                  variables=variables, local=True)
    except export.ExportError as error:
        raise EngineUnavailable(list(error.problems)) from None
    # The run's build, positions and logs stay out of Git (I-204).
    definitions.ensure_gitignore(repo_path)
    base = DEVELOPMENT_DIR if development else TRIGGER_DIR
    folder, lock = take_slot(Path(repo_path) / base / pipeline_uuid)
    notes = []
    try:
        box = Path(export.write(captured, str(folder / 'box'), force=True))
        if development:
            manifest_path = box / 'service.json'
            manifest = json.loads(manifest_path.read_text(encoding='utf-8'))
            notes = for_development_manifest(manifest, development_user)
            manifest_path.write_text(json.dumps(manifest, indent=2), encoding='utf-8')
        local_run._build_rust_blocks(box)
        data = folder / 'data'
        data.mkdir(parents=True, exist_ok=True)
        env = dict(
            local_run.engine_environment(
                box, data, _free_port(), secrets.token_urlsafe(24),
                project_secrets(captured),
            ),
            MAGE_SERVICE_STRICT_ENV='on',
            MAGE_SERVICE_PARENT_PID=str(os.getpid()),
            # A stream that stops on an error stops the engine, and so fails the run with
            # the stream's error; the engine kept running and the run showed as running
            # while nothing moved (I-789). Development runs show the stopped stream instead.
            **({} if development else dict(MAGE_SERVICE_EXIT_ON_STREAM_FAILURE='on')),
        )
        require_variables(box, env)
        binary = _first_engine(binaries, env)
    except BaseException:
        lock.close()
        raise
    return Prepared([str(binary), 'serve'], env, lock, notes)


def run(
    repo_path: str,
    pipeline_uuid: str,
    log: Callable[[str], None],
    prepared: Optional[Prepared] = None,
) -> None:
    """Runs the pipeline on the engine until the engine stops; raises when it fails."""
    prepared = prepared or prepare(repo_path, pipeline_uuid)
    command = prepared.command
    log(f'Streaming pipeline {pipeline_uuid} runs on the engine ({command[0]}).')
    try:
        # The engine holds the slot's lock too, so the slot stays taken until the engine
        # itself has stopped, after a killed run as well.
        process = subprocess.Popen(
            command, env=prepared.env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
            text=True, errors='replace',
            pass_fds=(prepared.lock.fileno(),) if prepared.lock is not None else (),
        )
        reason = None
        try:
            for line in process.stdout:
                line = line.rstrip('\n')
                log(line)
                if 'Stopping: stream ' in line:
                    reason = line.split('Stopping: ', 1)[1]
            code = process.wait()
        finally:
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=30)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()
    finally:
        if prepared.lock is not None:
            prepared.lock.close()
    if code != 0:
        raise RuntimeError(reason or f'The engine stopped with exit code {code}.')

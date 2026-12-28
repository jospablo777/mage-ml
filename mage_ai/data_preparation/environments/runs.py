"""
Running a block in an environment's interpreter, as the pipeline services' worker runs it.
"""
import json
import os
import subprocess
import sys
import tempfile
import threading
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from mage_ai.shared.processes import (
    HAS_PROCESS_GROUPS,
    stop_process_group,
    supervised_command,
)

from .base import (
    SUPPORTED_BLOCK_TYPES,
    WORKER,
    NamedWorker,
    PipelineEnvironmentError,
    format_bytes,
)
from .builds import ensure


def _json_variables(variables: Dict) -> Dict:
    """The variables a block can receive as JSON; other values are left out."""
    from datetime import date, datetime

    safe = {}
    for key, value in (variables or {}).items():
        if isinstance(value, (datetime, date)):
            safe[key] = value.isoformat()
            continue
        try:
            json.dumps(value)
        except (TypeError, ValueError):
            continue
        safe[key] = value
    return safe


def _forward(stream, sink) -> threading.Thread:
    def pump():
        for line in stream:
            sink(line)

    thread = threading.Thread(target=pump, daemon=True)
    thread.start()
    return thread


def dynamic_block_problem(block_uuid: str, environment) -> str:
    """Why a dynamic or replicated block cannot run where it is set to, and what to do."""
    if isinstance(environment, NamedWorker):
        return (f'Block {block_uuid} is dynamic or replicated, which cannot run in Python '
                f'worker "{environment.alias}" yet: choose MageML\'s Python for it in its '
                'settings, or make the block static.')
    return (f'Block {block_uuid} is dynamic or replicated, which cannot run in a pipeline '
            'environment yet; remove the environment from the pipeline settings or make the '
            'block static.')


def _missing_module_hint(environment, message: str, details: str) -> Optional[str]:
    """What to do about a module a worker does not have: the block's own import, or one of
    MageML's modules (a connector from a block template) that needs it."""
    import re

    # A merged environment (merges.py): the package goes into the block's own worker.
    environment = getattr(environment, 'worker', None) or environment
    match = re.search(r"No module named '([^']+)'", message)
    if not match or not isinstance(environment, NamedWorker):
        return None
    package = match.group(1).split('.')[0]
    where = f'{environment.relative_definition()}/pyproject.toml'
    files = re.findall(r'File "([^"]+)", line', details)
    mage_root = Path(__file__).resolve().parents[2]
    importer = next((f for f in reversed(files) if f.endswith('.py')), '')
    if importer and Path(importer).resolve().is_relative_to(mage_root):
        module = Path(importer).resolve().relative_to(mage_root.parent).with_suffix('')
        return (f'MageML\'s {".".join(module.parts)} needs {package}, which Python worker '
                f'"{environment.alias}" does not have: a worker has only its own packages. '
                f'Add {package} to {where} and lock it again, or run this block in MageML\'s '
                'Python.')
    return (f'Python worker "{environment.alias}" does not have {package}: add it to '
            f'{where} and lock it again.')


def _run_in_new_process(python, repo_path: str, request: Dict,
                        memory_limit: Optional[int] = None) -> Dict:
    """Runs one request in a worker process of its own (MAGE_WARM_WORKERS=0)."""
    from mage_ai.data_preparation import warm_workers

    read_fd, write_fd = os.pipe()
    process = subprocess.Popen(
        supervised_command([str(python), '-u', str(WORKER)]),
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        encoding='utf-8',
        errors='replace',
        env=warm_workers.worker_env(repo_path, write_fd),
        cwd=str(repo_path),
        pass_fds=(write_fd,),
        start_new_session=HAS_PROCESS_GROUPS,
    )
    os.close(write_fd)
    pumps = [
        _forward(process.stdout, lambda line: print(line, end='', flush=True)),
        _forward(process.stderr, lambda line: print(line, end='', file=sys.stderr, flush=True)),
    ]
    done, exceeded = threading.Event(), []
    warm_workers.watch_memory(process, memory_limit, done, exceeded)
    try:
        process.stdin.write(json.dumps(request) + '\n')
        process.stdin.write(json.dumps(dict(op='shutdown', id='bye')) + '\n')
        process.stdin.close()
        with os.fdopen(read_fd, encoding='utf-8') as replies:
            messages = [json.loads(line) for line in replies if line.strip()]
        process.wait()
    except BaseException:
        stop_process_group(process)
        raise
    finally:
        done.set()
        for pump in pumps:
            pump.join(timeout=5)
    result = next((m for m in messages if m.get('type') == 'result'), None)
    if result is None:
        if exceeded:
            raise warm_workers.MemoryLimitExceeded(exceeded[0], memory_limit)
        raise warm_workers.WorkerExited(process.returncode)
    return result


def _exit_message(environment, code: int) -> str:
    """Why a worker's process ended before the block's result, said for people."""
    import signal

    merged = getattr(environment, 'members', None)
    environment = getattr(environment, 'worker', None) or environment
    who = (f'Python worker "{environment.alias}"' if isinstance(environment, NamedWorker)
           else "The pipeline environment's Python")
    if merged:
        others = ', '.join(m for m in merged if m != getattr(environment, 'alias', None))
        who += f' (in the environment it shares with {others})'
    number = None
    if code is not None and code < 0:
        number = -code
    elif code is not None and HAS_PROCESS_GROUPS and 128 < code <= 128 + 64:
        # The supervisor (supervised_command) exits with 128 + the signal that ended it.
        number = code - 128
    if number:
        try:
            name = signal.Signals(number).name
        except ValueError:
            name = f'signal {number}'
        how = f'was stopped by {name} (exit code {code})'
        if number == getattr(signal, 'SIGKILL', 9):
            how += ', which the system sends when memory runs out'
    else:
        how = f'exited with code {code}'
    return (f'{who} {how} before the block returned its result. What the block printed last '
            'is in its log.')


def run_block(
    block, environment, code: Optional[str], input_vars: List, global_vars: Dict,
) -> Tuple[List[Any], List[Dict]]:
    """
    Runs a Python block in the environment (an Environment or a NamedWorker); returns its
    outputs and test results.
    """
    from mage_ai.pipeline_services.runtime import worker

    if block.type not in SUPPORTED_BLOCK_TYPES:
        raise PipelineEnvironmentError(
            f'{block.type} blocks cannot run in a pipeline environment yet; data loaders, '
            'transformers, data exporters and custom blocks can.'
        )
    python = ensure(environment)
    with tempfile.TemporaryDirectory(prefix='mage_environment_') as directory:
        directory = Path(directory)
        if code is not None:
            path = directory / f'{block.uuid}.py'
            path.write_text(code, encoding='utf-8')
        else:
            path = Path(block.file_path)
        inputs = []
        for index, value in enumerate(input_vars or []):
            folder = directory / 'inputs' / str(index)
            folder.mkdir(parents=True)
            inputs.append(worker.write_output(value, str(folder), 0))
        request = dict(
            id='block',
            block=dict(
                uuid=block.uuid,
                type=str(getattr(block.type, 'value', block.type)),
                file=str(path),
                configuration=block.configuration or {},
            ),
            inputs=inputs,
            kwargs=_json_variables(global_vars),
            output_dir=str(directory / 'outputs'),
            run_tests=True,
        )
        # In workers that run as one, the block reads its inputs as its own worker would.
        member = getattr(environment, 'worker', None)
        if member is not None:
            from .merges import table_libraries

            libraries = table_libraries(member)
            if libraries is not None:
                request['table_libraries'] = libraries
        # The block attempt's span (orchestration/traces.py): the block's code continues it.
        if os.environ.get('TRACEPARENT'):
            request['traceparent'] = os.environ['TRACEPARENT']
        # The block run's checkpoints folder, which the worker opens as the block's.
        checkpoint = (global_vars or {}).get('checkpoint')
        if getattr(checkpoint, 'directory', None):
            request['checkpoint_root'] = os.path.dirname(checkpoint.directory)
        repo_path = getattr(block, 'repo_path', None) or os.getcwd()
        from mage_ai.data_preparation import warm_workers

        limit = getattr(environment, 'memory_limit', None)
        try:
            if warm_workers.enabled():
                result = warm_workers.call(str(python), str(repo_path), str(WORKER), request,
                                           memory_limit=limit)
            else:
                result = _run_in_new_process(python, repo_path, request, memory_limit=limit)
        except warm_workers.MemoryLimitExceeded as exceeded:
            raise PipelineEnvironmentError(
                f'Python worker "{environment.alias}" used {format_bytes(exceeded.used)} of '
                f'memory, over its limit of {format_bytes(exceeded.limit)}, and was stopped. '
                f'Raise memory under [tool.mageml.worker] in '
                f'{environment.relative_definition()}/pyproject.toml, or give the block less '
                'data at once.'
            )
        except warm_workers.WorkerExited as exited:
            raise PipelineEnvironmentError(_exit_message(environment, exited.returncode))
        if not result.get('ok'):
            error = result.get('error') or {}
            details = error.get('details') or ''
            message = error.get('message') or 'The block failed.'
            hint = _missing_module_hint(environment, message, details)
            failure = PipelineEnvironmentError(
                message + (f' {hint}' if hint else '') + (f'\n\n{details}' if details else '')
            )
            # What decides a retry: the block's own error, not this one (shared/retry.py).
            failure.error_message = error.get('error_message') or message
            failure.error_types = error.get('types') or []
            failure.retryable = error.get('retryable', True)
            raise failure
        from mage_ai.shared import declared_datasets

        declared_datasets.add(result.get('datasets'))
        outputs = [worker.read_input(record) for record in result.get('outputs') or []]
        return outputs, list(result.get('tests') or [])

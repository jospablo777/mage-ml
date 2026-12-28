"""
Runs R code as a block: writes the inputs and variables to a job directory, runs the
mageml runner with Rscript and reads back the output and test results.

This module imports nothing of Mage's Block, so exported pipeline services load it on
its own (see mage_ai/pipeline_services/runtime/worker.py).
"""
import json
import os
import re
import tempfile
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, List, Optional

from mage_ai.data_preparation.models.constants import BlockType
from mage_ai.shared import stopping
from mage_ai.shared.error_hints import describe_exit, r_hint

from . import exchange, runtime

RUNNER = Path(__file__).parent / 'runner.R'
RESIDENT_RUNNER = Path(__file__).parent / 'resident_runner.R'
BLOCK_TYPES = (
    BlockType.DATA_LOADER, BlockType.TRANSFORMER, BlockType.DATA_EXPORTER, BlockType.CUSTOM,
)
# A conditional runs on its own, before the block it guards; it is never part of a chain.
EXECUTABLE_BLOCK_TYPES = BLOCK_TYPES + (BlockType.CONDITIONAL,)


# How R's error starts when the block's code does not parse: the file, line and column.
# The class of the condition that mageml::stop_retrying() raises.
STOP_CLASS = 'mageml_stop_retrying'
_PARSE_ERROR = re.compile(r'^\S*block(?:_\d+)?\.R:\d+:\d+: ')


class RBlockError(Exception):
    """
    An R block failed. The message holds R's error and the block's calls. Code that does not
    parse fails the same way each time, so it is not tried again (F-15).
    """

    def __init__(self, message: str, retryable: bool = True,
                 error_message: Optional[str] = None, error_types: Optional[List[str]] = None):
        super().__init__(message)
        self.retryable = retryable
        self.error_message = error_message
        self.error_types = error_types or []


def _retry_facts(job_dir: str) -> Dict:
    """What decides whether a failed job is tried again: R's message, the classes of its
    condition, and whether its code parsed and did not call mageml::stop_retrying()."""
    message = _read_text(os.path.join(job_dir, 'error.txt'))
    classes = _read_text(os.path.join(job_dir, 'error_class.txt')).split()
    return dict(
        retryable=_PARSE_ERROR.match(message) is None and STOP_CLASS not in classes,
        error_message=message or None,
        error_types=[name for name in classes if name not in ('error', 'condition')],
    )


@dataclass
class RRun:
    # The block's return value, in a list, or an empty list when it returned NULL.
    outputs: List[Any]
    # The name, whether it passed and the error message of each of the block's tests.
    tests: List[Dict] = field(default_factory=list)


def _read_text(path: str) -> str:
    if not os.path.exists(path):
        return ''
    with open(path, encoding='utf-8', errors='replace') as file:
        return file.read().strip()


def _write_json(job_dir: str, name: str, value: Any, private: bool = False) -> None:
    path = os.path.join(job_dir, name)
    # Settings with passwords are readable by the owner only; the job directory is
    # removed after the run.
    descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600 if private else 0o644)
    with os.fdopen(descriptor, 'w', encoding='utf-8') as file:
        json.dump(value, file, ensure_ascii=False, default=str)


class RChainError(RBlockError):
    """A block of an R chain failed; block_uuid names it."""

    def __init__(self, message: str, block_uuid: Optional[str], **facts):
        super().__init__(message, **facts)
        self.block_uuid = block_uuid


@dataclass
class RChainRun:
    """The last block's outputs, every block's tests (named `block: test`), each block's
    time, and the outputs of the blocks kept by position."""
    outputs: List[Any]
    tests: List[Dict]
    blocks: List[Dict]
    kept: Dict[int, List[Any]]


def _mageml_calls(job_dir: str) -> str:
    """For an error with no line of the block's code (inside mageml), the calls R was in, so
    the error says where it happened."""
    calls = _read_text(os.path.join(job_dir, 'calls.txt'))
    return f'(inside MageML)\n{calls}' if calls else ''


def _write_settings(job_dir: str, databases: Dict, secrets: Dict) -> None:
    """The io_config profiles and secrets the R code reads, in files only its user reads."""
    if databases:
        _write_json(job_dir, 'io_config.json', databases, private=True)
    if secrets:
        _write_json(job_dir, 'secrets.json', secrets, private=True)


def _run_job(config, libraries, job_dir: str, repo_path: Optional[str]) -> int:
    """Runs the job in the job folder with the R libraries it needs; returns Rscript's exit
    code."""
    env = dict(os.environ)
    env.pop('MAGE_R_LIBRARY', None)
    if libraries.rv is not None:
        env['MAGE_R_LIBRARY'] = str(libraries.rv)
    env['MAGE_R_MAGEML_LIBRARY'] = str(libraries.mageml)
    # R reads naive timestamps as UTC and shows them in the session's time zone.
    env['TZ'] = os.getenv('MAGE_R_TZ') or 'UTC'
    cwd = repo_path if repo_path and os.path.isdir(repo_path) else job_dir
    return runtime.run_r_job(config, RUNNER, RESIDENT_RUNNER, job_dir, env, cwd)


def _failure_text(job_dir: str, exit_code: int, block_uuid: str) -> str:
    """A failed R block's message: R's error, a hint when one helps, and the R calls."""
    message = _read_text(os.path.join(job_dir, 'error.txt'))
    calls = _read_text(os.path.join(job_dir, 'traceback.txt')) or _mageml_calls(job_dir)
    text = f'R block {block_uuid} failed: {message or describe_exit(exit_code, "Rscript")}'
    hint = r_hint(message)
    if hint:
        text += f'\n{hint}'
    if calls:
        text += f'\n\nR calls:\n{calls}'
    return text


def execute_r_chain(
    steps: List[Dict],
    input_vars: List = None,
    global_vars: Dict = None,
    repo_path: str = None,
    pipeline_uuid: str = None,
    execution_partition: str = None,
    environment: str = None,
) -> RChainRun:
    """
    Runs consecutive R blocks in one R session (mageml::run_chain): R starts and loads
    its packages once, and each block takes the previous block's value in memory. Each
    step is a dict with block_type, code, block_uuid and keep_output.
    """
    for step in steps:
        if step['block_type'] not in BLOCK_TYPES:
            raise RBlockError(f"R blocks cannot be {step['block_type']} blocks.")
    config = runtime.r_config(repo_path, environment)
    libraries = runtime.prepare(config)

    job_dir = stopping.track_folder(tempfile.mkdtemp(prefix='mage_r_chain_'))
    try:
        entries, warnings = exchange.write_inputs(input_vars or [], job_dir)
        values, skipped = exchange.globals_for_r(global_vars)
        if skipped:
            warnings.append(
                f'Variables {", ".join(skipped)} cannot be written as JSON and are not in '
                'global_vars.',
            )
        for warning in warnings:
            print(f'[R chain] {warning}')
        _write_json(job_dir, 'globals.json', values or {})
        chain = []
        databases = {}
        secrets = {}
        for position, step in enumerate(steps):
            name = f'block_{position + 1}.R'
            with open(os.path.join(job_dir, name), 'w', encoding='utf-8') as file:
                file.write(step['code'])
            databases.update(exchange.database_settings(step['code'], repo_path) or {})
            secrets.update(exchange.secret_values(step['code']))
            chain.append(dict(
                block_uuid=step['block_uuid'],
                block_type=str(step['block_type']),
                file=name,
                keep_output=bool(step.get('keep_output')),
            ))
        _write_json(job_dir, 'manifest.json', dict(
            block_type=str(steps[0]['block_type']),
            block_uuid=steps[0]['block_uuid'],
            pipeline_uuid=pipeline_uuid,
            execution_partition=execution_partition,
            inputs=entries,
            chain=chain,
        ))
        _write_settings(job_dir, databases, secrets)
        exit_code = _run_job(config, libraries, job_dir, repo_path)
        if exit_code != 0:
            block = _read_text(os.path.join(job_dir, 'error_block.txt')) or None
            raise RChainError(
                _failure_text(job_dir, exit_code, block or steps[0]['block_uuid']), block,
                **_retry_facts(job_dir),
            )

        def read_json(name, default):
            path = os.path.join(job_dir, name)
            if not os.path.exists(path):
                return default
            with open(path, encoding='utf-8') as file:
                return json.load(file) or default

        tests = read_json('tests.json', [])
        blocks = read_json('chain.json', [])
        kept = {}
        for position, step in enumerate(steps[:-1]):
            if step.get('keep_output'):
                kept_dir = os.path.join(job_dir, f'kept_{position + 1}')
                returned, value = exchange.read_output(kept_dir)
                kept[position] = [value] if returned else []
        outputs = []
        if steps[-1]['block_type'] != BlockType.DATA_EXPORTER:
            returned, value = exchange.read_output(job_dir)
            outputs = [value] if returned else []
        return RChainRun(outputs=outputs, tests=tests, blocks=blocks, kept=kept)
    finally:
        stopping.drop_folder(job_dir)


def execute_r_code(
    block_type: BlockType,
    code: str,
    input_vars: List = None,
    global_vars: Dict = None,
    repo_path: str = None,
    block_uuid: str = None,
    pipeline_uuid: str = None,
    execution_partition: str = None,
    environment: str = None,
) -> RRun:
    """Run R code as a block of block_type."""
    if block_type not in EXECUTABLE_BLOCK_TYPES:
        raise RBlockError(f'R blocks cannot be {block_type} blocks.')
    config = runtime.r_config(repo_path, environment)
    libraries = runtime.prepare(config)

    job_dir = stopping.track_folder(tempfile.mkdtemp(prefix='mage_r_'))
    try:
        entries, warnings = exchange.write_inputs(input_vars or [], job_dir)
        values, skipped = exchange.globals_for_r(global_vars)
        if skipped:
            warnings.append(
                f'Variables {", ".join(skipped)} cannot be written as JSON and are not in '
                'global_vars.',
            )
        for warning in warnings:
            print(f'[R block {block_uuid}] {warning}')
        # An empty dict, not a list, when there are no variables.
        _write_json(job_dir, 'globals.json', values or {})
        _write_json(job_dir, 'manifest.json', dict(
            block_type=str(block_type),
            block_uuid=block_uuid,
            pipeline_uuid=pipeline_uuid,
            execution_partition=execution_partition,
            inputs=entries,
        ))
        with open(os.path.join(job_dir, 'block.R'), 'w', encoding='utf-8') as file:
            file.write(code)
        databases = exchange.database_settings(code, repo_path)
        secrets = exchange.secret_values(code)
        _write_settings(job_dir, databases, secrets)
        exit_code = _run_job(config, libraries, job_dir, repo_path)
        if exit_code != 0:
            raise RBlockError(_failure_text(job_dir, exit_code, block_uuid),
                              **_retry_facts(job_dir))

        tests_path = os.path.join(job_dir, 'tests.json')
        tests = []
        if os.path.exists(tests_path):
            with open(tests_path, encoding='utf-8') as file:
                tests = json.load(file) or []
        if block_type == BlockType.DATA_EXPORTER:
            return RRun(outputs=[], tests=tests)
        returned, value = exchange.read_output(job_dir)
        return RRun(outputs=[value] if returned else [], tests=tests)
    finally:
        stopping.drop_folder(job_dir)

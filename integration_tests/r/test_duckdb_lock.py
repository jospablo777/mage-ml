"""
An R block waits for another process to close a DuckDB file, as Python and Rust blocks do,
up to MAGE_DUCKDB_LOCK_TIMEOUT seconds. It failed at once with "Could not set lock on file"
(I-1063).
"""
import subprocess
import sys
import time

import pytest

from mage_ai.data_preparation.models.block.r import RBlockError, execute_r_code
from mage_ai.data_preparation.models.constants import BlockType

CODE = '''
#* @data_loader
load_data <- function(...) {
  read_sql("SELECT 42 AS answer", database = "duckdb", profile = "default")
}
'''

HOLD = (
    'import sys, time, duckdb\n'
    'connection = duckdb.connect(sys.argv[1])\n'
    'print("held", flush=True)\n'
    'time.sleep(float(sys.argv[2]))\n'
)


@pytest.fixture
def project(tmp_path):
    (tmp_path / 'io_config.yaml').write_text(
        'version: 0.1.1\ndefault:\n  DUCKDB_DATABASE: lake.duckdb\n  DUCKDB_SCHEMA: main\n',
    )
    return tmp_path


def hold_the_file(project, seconds):
    """Another process with the database open for writing, for seconds."""
    holder = subprocess.Popen(
        [sys.executable, '-c', HOLD, str(project / 'lake.duckdb'), str(seconds)],
        stdout=subprocess.PIPE, text=True,
    )
    assert holder.stdout.readline().strip() == 'held', 'the holder did not open the file'
    return holder


def test_an_r_block_waits_for_the_other_process_to_close_the_file(project, monkeypatch):
    monkeypatch.setenv('MAGE_DUCKDB_LOCK_TIMEOUT', '60')
    holder = hold_the_file(project, 3)
    started = time.monotonic()
    try:
        run = execute_r_code(BlockType.DATA_LOADER, CODE, repo_path=str(project))
    finally:
        holder.wait(timeout=30)
    waited = time.monotonic() - started
    answer = run.outputs[0]['answer'].tolist()
    assert answer == [42], f'expected the query to return 42 after the wait, got {answer}'
    assert waited >= 2, f'the block ran in {waited:.1f} s, before the holder closed the file'


def test_an_r_block_stops_after_the_timeout_naming_the_setting(project, monkeypatch):
    monkeypatch.setenv('MAGE_DUCKDB_LOCK_TIMEOUT', '1')
    holder = hold_the_file(project, 60)
    try:
        with pytest.raises(RBlockError) as raised:
            execute_r_code(BlockType.DATA_LOADER, CODE, repo_path=str(project))
    finally:
        holder.kill()
        holder.wait(timeout=30)
    message = str(raised.value)
    assert 'MAGE_DUCKDB_LOCK_TIMEOUT' in message, (
        f'the error should name MAGE_DUCKDB_LOCK_TIMEOUT, got: {message}'
    )
    assert 'open for writing in another process' in message, (
        f'the error should say another process holds the file, got: {message}'
    )

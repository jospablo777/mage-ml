"""
How many Parquet row groups Polars reads ahead of what a query computes. Its default is 512:
storing a scan of 620 MB of local files held 3.8 GB, because the whole input was decoded
before the writer needed it (F-19). Twice the threads takes the same time, from local files
and over a connection with 50 ms of latency, with a third to half of the memory.

Polars reads the variable when each scan starts. It is set for this process and the programs
it starts (Rust blocks, workers), unless the user set it.
"""
import os

READ_AHEAD = 'POLARS_ROW_GROUP_PREFETCH_SIZE'


def _threads() -> int:
    configured = os.environ.get('POLARS_MAX_THREADS') or ''
    if configured.isdigit() and int(configured):
        return int(configured)
    try:
        return len(os.sched_getaffinity(0))
    except AttributeError:
        return os.cpu_count() or 8


def limit_read_ahead() -> None:
    os.environ.setdefault(READ_AHEAD, str(max(16, 2 * _threads())))

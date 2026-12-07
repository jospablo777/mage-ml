"""
Stops a server a CI step started in the background, as a deployment stops it (SIGTERM),
and checks that every process it started ended with it: kernels, the engine, workers.
Without it the runner killed them at the end of the job ("Terminate orphan process"), and a
server that left processes behind on a stop went unnoticed.

    python scripts/ci/stop_server.py PID [--timeout SECONDS]

Exits 1, after killing them, when the server or any of its processes is still running
after the timeout (60 s by default), and lists them.
"""
import argparse
import sys
import time

import psutil


def stop(pid: int, timeout: float) -> int:
    try:
        server = psutil.Process(pid)
    except psutil.NoSuchProcess:
        print(f'The server (pid {pid}) had already ended.')
        return 0
    # Every process it started, taken before the stop: a kernel in a session of its own
    # is still the server's child here.
    tree = [server] + server.children(recursive=True)
    started = time.monotonic()
    server.terminate()
    _, alive = psutil.wait_procs(tree, timeout=timeout)
    alive = [p for p in alive if _running(p)]
    if not alive:
        print(f'The server and its {len(tree) - 1} processes stopped in '
              f'{time.monotonic() - started:.1f} s.')
        return 0
    print(f'Still running {timeout:.0f} s after the server was asked to stop:')
    for process in alive:
        try:
            command = ' '.join(process.cmdline())[:160]
        except (psutil.NoSuchProcess, psutil.AccessDenied):
            command = '?'
        print(f'  pid {process.pid}: {command}')
        try:
            process.kill()
        except psutil.NoSuchProcess:
            pass
    return 1


def _running(process: psutil.Process) -> bool:
    try:
        return process.status() != psutil.STATUS_ZOMBIE
    except psutil.NoSuchProcess:
        return False


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument('pid', type=int)
    parser.add_argument('--timeout', type=float, default=60.0)
    args = parser.parse_args()
    return stop(args.pid, args.timeout)


if __name__ == '__main__':
    sys.exit(main())

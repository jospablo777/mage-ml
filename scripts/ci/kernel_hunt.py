"""
Looks for the kernel that stops taking runs after an interrupt (do_not_commit plan G1,
I-939), with jupyter_client and ipykernel alone, as the editor drives a kernel: a block
that sleeps, an interrupt at a random moment, the editor's usage request on the control
channel every half second, then the next run, which must answer within 10 seconds.

    python scripts/ci/kernel_hunt.py --rounds 200 [--mode signal|message] [--out DIR]

On a round that hangs it writes, before ending the kernel: where every thread of the kernel
is (py-spy dump, when py-spy is installed), the kernel's debug log, and the messages of the
round, and exits 1. If this never hangs where MageML's spec does, the cause is in how MageML
drives the kernel; if it hangs, it is ipykernel's, and this script is the reproduction to
report.
"""
import argparse
import json
import queue
import random
import shutil
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path


def main() -> int:
    from jupyter_client import KernelManager

    parser = argparse.ArgumentParser()
    parser.add_argument('--rounds', type=int, default=200)
    parser.add_argument('--mode', choices=('signal', 'message'), default='signal')
    parser.add_argument('--answer-seconds', type=float, default=10.0)
    parser.add_argument('--out', type=Path, default=Path('kernel-hunt'))
    args = parser.parse_args()
    args.out.mkdir(parents=True, exist_ok=True)

    folder = Path(tempfile.mkdtemp(prefix='kernel_hunt_'))
    log_path = args.out / 'kernel-debug.log'
    manager = KernelManager(connection_file=str(folder / 'kernel.json'))
    if args.mode == 'message':
        # ipykernel then turns an interrupt_request on the control channel into a
        # KeyboardInterrupt in user code, without a signal.
        manager.kernel_spec.interrupt_mode = 'message'
    with open(log_path, 'w') as log:
        manager.start_kernel(cwd=str(folder), stdout=log, stderr=log,
                             extra_arguments=['--debug'])
    client = manager.blocking_client()
    client.start_channels()
    client.wait_for_ready(timeout=60)

    stop = threading.Event()
    messages: 'queue.Queue[dict]' = queue.Queue()

    def read_iopub():
        while not stop.is_set():
            try:
                message = client.get_iopub_msg(timeout=0.2)
            except Exception:
                continue
            messages.put(dict(
                at=round(time.monotonic(), 3), channel='iopub', type=message['msg_type'],
                parent=(message.get('parent_header') or {}).get('msg_id'),
                parent_type=(message.get('parent_header') or {}).get('msg_type'),
                state=(message.get('content') or {}).get('execution_state'),
            ))

    def poll_usage():
        control = manager.blocking_client()
        control.start_channels(shell=False, iopub=False, stdin=False, hb=False)
        while not stop.is_set():
            try:
                control.control_channel.send(control.session.msg('usage_request', {}))
                control.control_channel.get_msg(timeout=5)
            except Exception:
                pass
            stop.wait(0.5)
        control.stop_channels()

    threads = [threading.Thread(target=read_iopub, daemon=True),
               threading.Thread(target=poll_usage, daemon=True)]
    for thread in threads:
        thread.start()

    def reply(msg_id: str, timeout: float):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            try:
                message = client.get_shell_msg(timeout=max(0.05, deadline - time.monotonic()))
            except Exception:
                continue
            if (message.get('parent_header') or {}).get('msg_id') == msg_id:
                return message
        return None

    failed = None
    started = time.monotonic()
    for round_ in range(1, args.rounds + 1):
        sleeper = client.execute('import time\nprint("waiting", flush=True)\ntime.sleep(3600)')
        time.sleep(random.uniform(0.05, 1.0))
        manager.interrupt_kernel()
        first = reply(sleeper, 30)
        if first is None:
            failed = (round_, 'the interrupted run never replied')
            break
        following = client.execute('1 + 1')
        answer = reply(following, args.answer_seconds)
        if answer is None:
            failed = (round_, f'the run after the interrupt got no reply in '
                              f'{args.answer_seconds:.0f} s')
            break
        if round_ % 20 == 0:
            print(f'{round_} rounds, {time.monotonic() - started:.0f} s', flush=True)

    rounds = []
    while not messages.empty():
        rounds.append(messages.get())
    (args.out / 'messages.jsonl').write_text('\n'.join(json.dumps(m) for m in rounds[-400:]))
    if failed:
        round_, why = failed
        print(f'Round {round_}: {why} (mode {args.mode}).', flush=True)
        pid = getattr(manager.provisioner, 'pid', None)
        if pid and shutil.which('py-spy'):
            dump = subprocess.run(['py-spy', 'dump', '--locals', '--pid', str(pid)],
                                  capture_output=True, text=True, timeout=60)
            (args.out / 'py-spy.txt').write_text(dump.stdout + dump.stderr)
            print(dump.stdout[-6000:], flush=True)
        elif pid:
            print('py-spy is not installed: no thread dump.', flush=True)
    else:
        print(f'{args.rounds} rounds without a hang (mode {args.mode}, '
              f'{time.monotonic() - started:.0f} s).', flush=True)

    stop.set()
    client.stop_channels()
    manager.shutdown_kernel(now=True)
    shutil.rmtree(folder, ignore_errors=True)
    return 1 if failed else 0


if __name__ == '__main__':
    sys.exit(main())

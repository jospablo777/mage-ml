"""
Block runs whose kernel stopped under them (I-879).

A block that killed its kernel (os._exit, a crash in a library written in C, the system
ending it for memory) never sent the idle state that ends its run: the editor showed it
running without end, and every block run after it waited behind it. While blocks run, the
kernel output reader checks the kernel each second it has nothing to read; when the kernel
stopped, or is another process than the one the runs started on, it ends each run with an
error saying why and starts a new kernel.
"""
from typing import Optional

from mage_ai.server.active_kernel import get_active_kernel, restart_kernel
from mage_ai.server.logger import Logger

logger = Logger().new_server_logger(__name__)

SIGNALS = {
    9: 'it was killed (signal 9), most often for using more memory than the machine has',
    11: 'it crashed (signal 11), most often in a library written in C',
    6: 'it aborted (signal 6), most often in a library written in C',
}


def cause_of(exit_code: Optional[int]) -> str:
    if exit_code is None:
        return 'it stopped'
    if exit_code < 0:
        return SIGNALS.get(-exit_code, f'it was stopped by signal {-exit_code}')
    return f'it exited with code {exit_code}'


class KernelWatch:
    def __init__(self, running):
        # running(): the msg_ids of the block runs in progress.
        self.running = running
        self.pid = None
        # The kernel process the runs started on: once Jupyter restarted it (its own
        # restarter can be first), its exit code still tells why it stopped.
        self.process = None

    def check(self) -> Optional[dict]:
        """On the kernel output reader's thread: what happened to the kernel of the runs in
        progress, or None while it serves them."""
        kernel = get_active_kernel()
        provisioner = getattr(kernel, 'provisioner', None)
        pid = getattr(provisioner, 'pid', None)
        msg_ids = list(self.running())
        if not msg_ids:
            self.pid = pid
            self.process = getattr(provisioner, 'process', None)
            return None
        try:
            alive = kernel.is_alive()
        except Exception:
            return None
        if not alive:
            process = getattr(provisioner, 'process', None)
            try:
                code = process.poll() if process is not None else None
            except Exception:
                code = None
            return dict(cause=cause_of(code), msg_ids=msg_ids, restart=True)
        if self.pid is not None and pid is not None and pid != self.pid:
            # Restarted under the runs: the old process's exit code says why, when it has
            # one; "it was restarted" hid an exit or a crash that came first (I-915).
            try:
                code = self.process.poll() if self.process is not None else None
            except Exception:
                code = None
            self.pid = pid
            self.process = getattr(provisioner, 'process', None)
            cause = cause_of(code) if code is not None else 'it was restarted'
            return dict(cause=cause, msg_ids=msg_ids, restart=False)
        if self.pid is None:
            self.pid = pid
            self.process = getattr(provisioner, 'process', None)
        return None

    def restart(self) -> None:
        """On the reader's thread: a new kernel for the next run."""
        try:
            restart_kernel()
            provisioner = getattr(get_active_kernel(), 'provisioner', None)
            self.pid = getattr(provisioner, 'pid', None)
            self.process = getattr(provisioner, 'process', None)
        except Exception:
            logger.exception('Starting a new kernel after the last one stopped failed')

"""
Block runs whose kernel stopped under them (I-879).

A block that killed its kernel (os._exit, a crash in a library written in C, the system
ending it for memory) never sent the idle state that ends its run: the editor showed it
running without end, and every block run after it waited behind it. While blocks run, the
kernel output reader checks the kernel each second it has nothing to read; when the kernel
stopped, or is another process than the one the runs started on, it ends each run with an
error saying why and starts a new kernel.
"""
import os
import signal
import time
from typing import Callable, Iterable, Optional, Tuple

from mage_ai.server.active_kernel import get_active_kernel, restart_kernel
from mage_ai.server.kernel_output_parser import RUN_REQUESTS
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


# A run the kernel does not take: sent, the kernel idle, nothing from it for this long.
UNANSWERED_SECONDS = float(os.getenv('MAGE_KERNEL_UNANSWERED_SECONDS', '30') or 30)
UNANSWERED_CAUSE = (
    'it did not take the run: nothing came back from it for {seconds:.0f} seconds while it '
    'had nothing else to run (seen after an interrupt)'
)
INTERRUPT_CAUSE = (
    'it did not recover from the interrupt: it stayed busy with the interrupted block and sent '
    'nothing for {seconds:.0f} seconds, so the runs after it could not start'
)

# The kernel prints every thread's stack to the server's log on SIGUSR1 (active_kernel
# starts it so): asked before a kernel that stopped taking runs is replaced, so its log says
# where the kernel was (I-939: plain ipykernel never stopped in 400 interrupts on CI's
# runner, so something MageML runs in the kernel holds it).
STACKS_SIGNAL = getattr(signal, 'SIGUSR1', None)


def dump_kernel_stacks(pid: Optional[int]) -> None:
    from mage_ai.server.active_kernel import active_kernel

    # Only a kernel MageML started with the handler: SIGUSR1 ends a process without one.
    if pid is None or STACKS_SIGNAL is None or \
            getattr(active_kernel, 'stacks_on_signal', False) is not True:
        return
    try:
        os.kill(pid, STACKS_SIGNAL)
    except OSError as error:
        logger.info(f'The kernel {pid} could not print its stacks: {error}')
        return
    logger.warning(f'The kernel {pid} prints its threads\' stacks below, before it is replaced')
    time.sleep(1)


# When the editor last interrupted the kernel (time.monotonic), from interrupted().
_interrupted_at: Optional[float] = None


def interrupted() -> None:
    """Called when the kernel is interrupted (active_kernel.interrupt_kernel)."""
    global _interrupted_at
    _interrupted_at = time.monotonic()


class KernelWatch:
    def __init__(
        self,
        running,
        waiting: Optional[Callable[[], Iterable[Tuple[str, float]]]] = None,
    ):
        # running(): the msg_ids of the block runs in progress.
        self.running = running
        # waiting(): (msg_id, sent at, time.monotonic) of the runs sent that the kernel has not
        # started.
        self.waiting = waiting
        self.pid = None
        # The kernel process the runs started on: once Jupyter restarted it (its own
        # restarter can be first), its exit code still tells why it stopped.
        self.process = None
        # The kernel's last state (busy, idle) and when it last sent anything.
        self.state = None
        # When the kernel last turned busy: an interrupt after it was of the run in progress.
        self.busy_since = None
        self.last_message = time.monotonic()
        # When restart() last gave a new kernel.
        self.restarted_at = None

    def seen(self, message: dict) -> None:
        """On the reader's thread, for each message of the kernel."""
        parent = (message.get('parent_header') or {}).get('msg_type')
        if parent and parent not in RUN_REQUESTS:
            # The editor asks the kernel for its CPU and memory use every 5 seconds (control
            # channel), and the kernel says busy, then idle, for each. Those said nothing
            # about the runs: the quiet a run that was not taken leaves never reached
            # UNANSWERED_SECONDS, and an idle after a usage request hid a busy block (I-965).
            return
        self.last_message = time.monotonic()
        if message.get('msg_type') == 'status':
            state = (message.get('content') or {}).get('execution_state')
            if state == 'busy' and self.state != 'busy':
                self.busy_since = self.last_message
            self.state = state

    def _unanswered(self) -> Optional[dict]:
        """
        Runs the kernel has not taken while it had nothing else to do (I-939). In CI, after
        an interrupt, the kernel process lived but never answered the next run, not even
        busy: the editor showed the block running without end. Only when the kernel's last
        state was idle, so a run queued behind a long one (or a whole pipeline run in the
        kernel) never counts, and only after nothing at all came back since the run was sent.
        """
        # Also: busy since before an interrupt, and quiet. CI's log (03b322ac9, 3 of 3
        # attempts) showed the KeyboardInterrupt come back and then no idle, so the next run
        # waited behind a kernel that never left the interrupted block. A busy kernel that
        # was not interrupted never counts: a long block is quiet too.
        stuck = (
            self.state == 'busy'
            and _interrupted_at is not None
            and self.busy_since is not None
            and _interrupted_at >= self.busy_since
        )
        if self.waiting is None or not (self.state == 'idle' or stuck):
            return None
        waiting = list(self.waiting())
        if not waiting:
            return None
        since = max(self.last_message, min(sent for _, sent in waiting))
        if stuck:
            since = max(since, _interrupted_at)
        if time.monotonic() - since < UNANSWERED_SECONDS:
            return None
        self.state = None
        return dict(
            cause=(INTERRUPT_CAUSE if stuck else UNANSWERED_CAUSE).format(
                seconds=UNANSWERED_SECONDS),
            msg_ids=[msg_id for msg_id, _ in waiting],
            restart=True,
        )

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
        return self._unanswered()

    def left_by_restart(self) -> Optional[dict]:
        """
        After restart(): runs sent while the new kernel was starting went to the old one and
        will never answer; they end readably too. A run sent during the restart after a quiet
        kernel (I-939) waited without end.
        """
        if self.waiting is None or self.restarted_at is None:
            return None
        left = [msg_id for msg_id, sent in self.waiting() if sent <= self.restarted_at]
        if not left:
            return None
        return dict(
            cause='it was being replaced by a new kernel when the run was sent',
            msg_ids=left,
            restart=False,
        )

    def restart(self) -> None:
        """On the reader's thread: a new kernel for the next run."""
        try:
            self.state = None
            dump_kernel_stacks(self.pid)
            restart_kernel()
            self.restarted_at = time.monotonic()
            provisioner = getattr(get_active_kernel(), 'provisioner', None)
            self.pid = getattr(provisioner, 'pid', None)
            self.process = getattr(provisioner, 'process', None)
        except Exception:
            logger.exception('Starting a new kernel after the last one stopped failed')

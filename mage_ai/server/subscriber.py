import asyncio
from concurrent.futures import ThreadPoolExecutor
from queue import Empty

from mage_ai.server.active_kernel import (
    close_retired_clients,
    get_active_kernel_client,
    set_output_reader_running,
)
from mage_ai.server.logger import Logger

logger = Logger().new_server_logger(__name__)


async def get_messages(callback=None, watch=None, on_lost=None):
    """
    Reads the kernel's output and passes each message to callback. With watch (a
    kernel_watch.KernelWatch) and on_lost, each second without output while blocks run checks
    the kernel; on_lost gets, on the event loop, the runs of a kernel that stopped.
    """
    loop = asyncio.get_running_loop()
    set_output_reader_running(True)
    try:
        with ThreadPoolExecutor(max_workers=1, thread_name_prefix='kernel-output') as executor:
            await _read(loop, executor, callback, watch, on_lost)
    finally:
        set_output_reader_running(False)
        close_retired_clients()


async def _read(loop, executor, callback, watch=None, on_lost=None):
    def read():
        # A client a restart replaced is closed here, on the only thread that reads clients,
        # once no read is using it.
        close_retired_clients()
        return get_active_kernel_client().get_iopub_msg(timeout=1)

    while True:
        try:
            message = await loop.run_in_executor(executor, read)
            if watch is not None:
                watch.seen(message)
            if message.get('content'):
                if callback:
                    callback(message)
                else:
                    logger.warning('No callback for kernel output')
        except Empty:
            if watch is not None and on_lost is not None:
                try:
                    lost = await loop.run_in_executor(executor, watch.check)
                    if lost:
                        on_lost(lost)
                        if lost.get('restart'):
                            await loop.run_in_executor(executor, watch.restart)
                            left = getattr(watch, 'left_by_restart', None)
                            left = await loop.run_in_executor(executor, left) if left else None
                            if left:
                                on_lost(left)
                except Exception:
                    logger.exception('Checking the kernel of the running blocks failed')
            continue
        except Exception:
            logger.exception('Failed to process kernel output')
            await asyncio.sleep(1)

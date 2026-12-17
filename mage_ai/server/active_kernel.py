import asyncio
import os
import signal
import threading
import time
import uuid
from typing import Dict, List, Optional

from jupyter_client import KernelClient, KernelManager
from jupyter_client.kernelspec import NoSuchKernel

from mage_ai.data_preparation.models.project import Project
from mage_ai.data_preparation.models.project.constants import FeatureUUID
from mage_ai.server.kernels import (
    DEFAULT_KERNEL_NAME,
    KernelName,
    kernel_managers,
    use_private_sockets,
)
from mage_ai.server.logger import Logger
from mage_ai.services.spark.constants import ComputeServiceUUID
from mage_ai.services.spark.utils import get_compute_service
from mage_ai.services.ssh.aws.emr.utils import cluster_info_from_tunnel

logger = Logger().new_server_logger(__name__)


class ActiveKernel:
    def __init__(self):
        self.kernel = kernel_managers[DEFAULT_KERNEL_NAME]
        self.kernel_client = self.kernel.client()
        # Clients replaced while the kernel output reader may still be reading them: it
        # closes them on its own thread, since a zmq socket closed from another thread while
        # in use fails, or crashes libzmq.
        self.retired_clients: List[KernelClient] = []
        self.output_reader_running = False
        # Whether the kernel was started printing its stacks on SIGUSR1 (_kernel_arguments).
        self.stacks_on_signal = False
        self.lock = threading.Lock()


active_kernel = ActiveKernel()


STACKS_LINE = ("__import__('faulthandler').register(__import__('signal').SIGUSR1, "
               "file=__import__('sys').__stderr__, all_threads=True)")


def _kernel_arguments(kernel_name: str) -> List[str]:
    """
    A Python kernel keeps no IPython history: each block run wrote its code, about 6 KB, to
    ~/.ipython/profile_default/history.sqlite, which grew without end (52 MB on one machine)
    and cost 1 ms a run on a calm drive and 30 ms on a busy one. In and Out still work.

    It prints every thread's stack to its stderr (the server's log) on SIGUSR1, which the
    kernel watch sends before it replaces a kernel that stopped taking runs (I-939). One
    statement that binds no name in the person's namespace.
    """
    if kernel_name != KernelName.PYTHON3:
        return []
    arguments = ['--HistoryManager.enabled=False']
    if hasattr(signal, 'SIGUSR1'):
        arguments.append(f'--IPKernelApp.exec_lines={STACKS_LINE}')
    return arguments


def _kernel_cwd() -> Optional[str]:
    """
    The folder the kernel runs blocks in: the project, as in triggered runs (the engine's
    worker), mage run and R and Rust blocks. The kernel inherited the folder mage start was
    started from, so a relative path such as data/orders.parquet worked in a triggered run
    and failed in the editor, or read another file (I-1061).
    """
    from mage_ai.settings.repo import get_repo_path

    path = get_repo_path()
    return path if path and os.path.isdir(path) else None


def _replace_client(client: KernelClient) -> None:
    """
    Makes client the active one and closes the one it replaces. A replaced client left to the
    garbage collector froze the web server: the collector runs on the server's thread, and the
    client's zmq context waited without end for messages a restarted kernel never took.
    """
    from mage_ai.kernels.models import close_client

    # A client copies the kernel manager's session and counts its requests from 0, so each
    # client after a restart sent the ids the one before it had sent (..._1 for the first
    # run again), and records kept by id could take a new run for an old one (I-1043).
    session = getattr(client, 'session', None)
    if session is not None:
        session.session = str(uuid.uuid4())
    with active_kernel.lock:
        previous = active_kernel.kernel_client
        active_kernel.kernel_client = client
        if previous is None or previous is client:
            return
        if active_kernel.output_reader_running:
            active_kernel.retired_clients.append(previous)
            return
    close_client(previous)


def close_retired_clients() -> None:
    """Closes the replaced clients; the kernel output reader calls it on its thread."""
    from mage_ai.kernels.models import close_client

    with active_kernel.lock:
        retired, active_kernel.retired_clients = active_kernel.retired_clients, []
    for client in retired:
        close_client(client)


def set_output_reader_running(running: bool) -> None:
    with active_kernel.lock:
        active_kernel.output_reader_running = running


def switch_active_kernel(
    kernel_name: KernelName,
    emr_config: Dict = None,
) -> None:
    """
    Switches the active kernel to the specified kernel name, handling its startup and
    shutdown.

    This function switches the active kernel to the specified kernel name, shutting down any
    currently active kernel and starting the new kernel. It also updates the active kernel and
    its client. If the specified kernel is PySpark, it configures the active EMR cluster through
    the 'emr_cluster_manager'.

    This method logs various information and handles exceptions for different scenarios.

    Args:
        kernel_name (KernelName): The name of the kernel to switch to.
        emr_config (Dict, optional): Configuration settings for EMR (Elastic MapReduce).
            Defaults to None.

    Returns:
        None: This function does not return anything.

    Raises:
        NoSuchKernel: If the specified kernel is not available.
        Exception: If the specified kernel is PySpark and is not installed,
            it provides instructions for installation.

    Note:
        Ensure the necessary dependencies and configurations are set up for the desired kernels.
    """
    logger.info(f'Switch active kernel: {kernel_name}')
    if kernel_managers[kernel_name].is_alive():
        logger.info(f'Kernel {kernel_name} is already alive.')
        return

    for kernel in kernel_managers.values():
        if kernel.is_alive():
            logger.info(f'Shut down current kernel {kernel}.')
            kernel.request_shutdown()

    try:
        new_kernel = kernel_managers[kernel_name]
        arguments = _kernel_arguments(kernel_name)
        use_private_sockets(new_kernel)
        new_kernel.start_kernel(extra_arguments=arguments, cwd=_kernel_cwd())
        active_kernel.stacks_on_signal = any(STACKS_LINE in a for a in arguments)
        active_kernel.kernel = new_kernel
        _replace_client(new_kernel.client())
        if kernel_name == KernelName.PYSPARK:
            from mage_ai.cluster_manager.aws.emr_cluster_manager import (
                emr_cluster_manager,
            )

            should_set_active = True
            auto_creation = True
            cluster_id = None
            project = Project()

            if project.is_feature_enabled(FeatureUUID.COMPUTE_MANAGEMENT):
                if ComputeServiceUUID.AWS_EMR == get_compute_service(
                    emr_config=emr_config,
                    kernel_name=kernel_name,
                ):
                    auto_creation = False
                    should_set_active = False

                    cluster_info = cluster_info_from_tunnel()

                    if cluster_info:
                        from mage_ai.services.compute.models import ComputeService

                        cluster_id = cluster_info.get('id') or None
                        compute_service = ComputeService(project=project)
                        cluster = compute_service.get_cluster_details(cluster_id=cluster_id)

                        should_set_active = cluster.has_dns_name if cluster else False

            if should_set_active:
                emr_cluster_manager.set_active_cluster(
                    auto_creation=auto_creation,
                    auto_selection=True,
                    cluster_id=cluster_id,
                    emr_config=emr_config,
                )
    except NoSuchKernel as e:
        if kernel_name == KernelName.PYSPARK:
            raise Exception(
                'PySpark kernel is not installed. Please follow the instructions in '
                'https://github.com/jospablo777/mage-ml/blob/main/docs-md/integrations/compute/'
                'spark-pyspark.md '
                'to install it.'
            ) from e
        else:
            raise e


def get_active_kernel() -> KernelManager:
    return active_kernel.kernel


def get_active_kernel_name() -> str:
    return active_kernel.kernel.kernel_name


def get_active_kernel_client() -> KernelClient:
    return active_kernel.kernel_client


def interrupt_kernel() -> None:
    from mage_ai.server import kernel_watch

    kernel_watch.interrupted()
    active_kernel.kernel.interrupt_kernel()


# Set while the kernel can take runs, cleared while restart_kernel replaces it: a run sent
# meanwhile went to the old kernel and never answered (I-939).
kernel_ready = threading.Event()
kernel_ready.set()


def restart_kernel(now: bool = False) -> None:
    """A new kernel. now: kill the old one at once, for one that died or stopped answering
    (a graceful shutdown waits for a kernel that will not answer)."""
    kernel_ready.clear()
    started = time.monotonic()
    logger.info(f'Restarting the kernel{" (killing the old one)" if now else ""}')
    try:
        # The project folder now: a restart reused the folder of the first start, which
        # may be gone (a project switched or deleted), and failed with FileNotFoundError.
        active_kernel.kernel.restart_kernel(now=now, cwd=_kernel_cwd())
        logger.info(f'Kernel restarted in {time.monotonic() - started:.1f} s; '
                    'replacing its client')
        _replace_client(active_kernel.kernel.client())
        logger.info(f'Kernel ready in {time.monotonic() - started:.1f} s')
    finally:
        kernel_ready.set()


async def wait_until_kernel_ready(timeout: float = 120) -> bool:
    """Waits, without holding the event loop, while the kernel is being replaced."""
    if kernel_ready.is_set():
        return True
    logger.info('A run waits for the kernel being replaced')
    started = time.monotonic()
    deadline = started + timeout
    while not kernel_ready.is_set():
        if time.monotonic() > deadline:
            logger.warning(f'The kernel was still being replaced after {timeout:.0f} s; '
                           'the run is sent anyway')
            return False
        await asyncio.sleep(0.1)
    logger.info(f'The run waited {time.monotonic() - started:.1f} s for the new kernel')
    return True


def start_kernel() -> None:
    arguments = _kernel_arguments(active_kernel.kernel.kernel_name)
    use_private_sockets(active_kernel.kernel)
    active_kernel.kernel.start_kernel(extra_arguments=arguments, cwd=_kernel_cwd())
    active_kernel.stacks_on_signal = any(STACKS_LINE in a for a in arguments)
    _replace_client(active_kernel.kernel.client())

import atexit
import os
import shutil
import tempfile
from typing import Optional

from jupyter_client import KernelManager

from mage_ai.data_preparation.models.constants import PipelineType
from mage_ai.shared.enum import StrEnum


class KernelName(StrEnum):
    PYSPARK = 'pysparkkernel'
    PYTHON3 = 'python3'


PIPELINE_TO_KERNEL_NAME = {
    PipelineType.INTEGRATION: KernelName.PYTHON3,
    PipelineType.DATABRICKS: KernelName.PYTHON3,
    PipelineType.PYTHON: KernelName.PYTHON3,
    PipelineType.PYSPARK: KernelName.PYSPARK,
    PipelineType.STREAMING: KernelName.PYTHON3,
}


DEFAULT_KERNEL_NAME = KernelName.PYTHON3


kernel_managers = dict(
    python3=KernelManager(),
    pysparkkernel=KernelManager(
        kernel_name='pysparkkernel',
    ),
)


# Room left in a Unix socket path (104 bytes on macOS, 108 on Linux) for the kernel's name
# and "-<port>" after the folder.
_SOCKET_FOLDER_MAX = 70
_socket_folder: Optional[str] = None


def _make_socket_folder() -> str:
    """A folder of this process in Jupyter's runtime folder (mode 0700, removed at exit); a
    private temporary folder when that path is too long for a socket."""
    from jupyter_core.paths import jupyter_runtime_dir

    try:
        runtime = jupyter_runtime_dir()
        os.makedirs(runtime, mode=0o700, exist_ok=True)
        folder = tempfile.mkdtemp(prefix='mage-', dir=runtime)
        if len(folder) <= _SOCKET_FOLDER_MAX:
            return folder
        shutil.rmtree(folder, ignore_errors=True)
    except OSError:
        pass
    return tempfile.mkdtemp(prefix='mage-kernel-')


def use_private_sockets(manager: KernelManager) -> None:
    """
    The kernel's sockets as Unix sockets in a folder only this user can open. Over TCP on
    127.0.0.1 any local process, another user's included, could subscribe to the kernel's
    IOPub socket, which takes no key, and read every block's output; ipykernel warned about
    it at each start. ZeroMQ has no ipc transport on Windows, which keeps TCP.
    """
    global _socket_folder

    if os.name == 'nt' or manager.has_kernel:
        return
    if _socket_folder is None or not os.path.isdir(_socket_folder):
        _socket_folder = _make_socket_folder()
        atexit.register(shutil.rmtree, _socket_folder, True)
    manager.transport = 'ipc'
    manager.ip = os.path.join(_socket_folder, manager.kernel_name or 'kernel')

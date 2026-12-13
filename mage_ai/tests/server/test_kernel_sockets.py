"""
The editor's kernel listens on Unix sockets in a folder only its user can open. Over TCP on
127.0.0.1 any local process, another user's included, could subscribe to the kernel's IOPub
socket, which takes no key, and read every block's output: a subscriber with no key heard
`print("secret-4711")` run through the kernel (Linux campaign, L-050).
"""
import os
import stat
import sys
import time
import unittest

import psutil
import zmq


@unittest.skipIf(sys.platform == 'win32', 'ZeroMQ has no ipc transport on Windows')
class KernelSocketsTest(unittest.TestCase):
    def test_a_local_process_with_no_key_hears_nothing(self):
        from jupyter_client import KernelManager

        from mage_ai.server.kernels import use_private_sockets

        manager = KernelManager()
        use_private_sockets(manager)
        manager.start_kernel()
        self.addCleanup(manager.shutdown_kernel, now=True)
        client = manager.blocking_client()
        client.start_channels()
        self.addCleanup(client.stop_channels)
        client.wait_for_ready(timeout=60)

        # A subscriber with no key on every TCP port the kernel listens on, as any local
        # process can make. ipykernel keeps one: a PULL socket for forked children's output,
        # which sends nothing.
        kernel = psutil.Process(manager.provisioner.process.pid)
        ports = [c.laddr.port for c in kernel.net_connections(kind='inet')
                 if c.status == psutil.CONN_LISTEN]
        context = zmq.Context()
        self.addCleanup(context.destroy, linger=0)
        listeners = []
        for port in ports:
            listener = context.socket(zmq.SUB)
            listener.setsockopt(zmq.SUBSCRIBE, b'')
            listener.connect(f'tcp://127.0.0.1:{port}')
            listeners.append(listener)
        time.sleep(0.5)

        heard = []
        reply = client.execute_interactive(
            'print("secret-4711")', timeout=30,
            output_hook=lambda message: heard.append(message['content'].get('text', '')),
        )
        self.assertEqual(reply['content']['status'], 'ok')
        self.assertIn('secret-4711\n', heard)
        overheard = []
        deadline = time.monotonic() + 1
        while time.monotonic() < deadline:
            for listener in listeners:
                while listener.poll(10):
                    overheard.append(listener.recv_multipart())
        self.assertEqual(overheard, [])

        folder = os.path.dirname(manager.ip)
        self.assertEqual(stat.S_IMODE(os.stat(folder).st_mode), 0o700)
        self.assertTrue(any(name.startswith(os.path.basename(manager.ip))
                            for name in os.listdir(folder)))

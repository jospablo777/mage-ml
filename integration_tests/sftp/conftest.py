"""The SFTP source's tests: a folder of the compose SSH bastion, and a client to fill it."""
import io
import subprocess
import uuid

import paramiko
import pytest


@pytest.fixture
def sftp(ssh_bastion):
    """A folder of the bastion's home used by one test, with an SFTP client to fill it."""
    transport = paramiko.Transport((ssh_bastion['host'], ssh_bastion['port']))
    transport.connect(username=ssh_bastion['user'], password=ssh_bastion['password'])
    client = paramiko.SFTPClient.from_transport(transport)
    folder = f'it_{uuid.uuid4().hex[:10]}'
    client.mkdir(folder)

    def put(path, body, mtime):
        parts = path.split('/')
        for depth in range(1, len(parts)):
            directory = '/'.join([folder, *parts[:depth]])
            try:
                client.stat(directory)
            except FileNotFoundError:
                client.mkdir(directory)
        target = f'{folder}/{path}'
        client.putfo(io.BytesIO(body if isinstance(body, bytes) else body.encode()), target)
        client.utime(target, (mtime, mtime))

    yield dict(ssh_bastion, folder=folder, put=put)
    subprocess.run(['docker', 'exec', ssh_bastion['container'], 'rm', '-rf',
                    f'/home/mage/{folder}'], check=False)
    client.close()
    transport.close()

"""Fixtures of the Kubernetes tests: one kind cluster namespace for the session."""
import subprocess

import pytest

from integration_tests.deploy.test_kubernetes_block_jobs import (
    CLUSTER,
    IMAGE,
    NAMESPACE,
    SERVER,
)


@pytest.fixture(scope='session')
def kubeconfig(tmp_path_factory):
    path = tmp_path_factory.mktemp('kube') / 'config'
    path.write_text(subprocess.run(['kind', 'get', 'kubeconfig', '--name', CLUSTER],
                                   capture_output=True, text=True, check=True).stdout)

    def kubectl(*arguments, **kwargs):
        return subprocess.run(['kubectl', '--kubeconfig', str(path), *arguments],
                              capture_output=True, text=True, **kwargs)

    # From the host when it can, as the deploy test loads its image: a kind node may not
    # reach a registry on its own. Where loading fails (a multi-platform image in Docker's
    # containerd store, as on CI's runners), the node pulls it.
    if subprocess.run(['docker', 'image', 'inspect', IMAGE], capture_output=True).returncode:
        subprocess.run(['docker', 'pull', IMAGE], capture_output=True)
    subprocess.run(['kind', 'load', 'docker-image', IMAGE, '--name', CLUSTER],
                   capture_output=True)
    kubectl('create', 'namespace', NAMESPACE, check=True)
    kubectl('apply', '-f', '-', input=SERVER, check=True)
    kubectl('wait', '--namespace', NAMESPACE, '--for=condition=Ready', 'pod/mage-server',
            '--timeout=180s', check=True)
    try:
        yield path
    finally:
        kubectl('delete', 'namespace', NAMESPACE, '--wait=false')

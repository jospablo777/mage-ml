"""
Heavy blocks on Kubernetes (HEAVY_BLOCKS.md), on a kind cluster made for the test: a pod
stands in for MageML's server pod (the Job mounts its volumes), and the job manager runs a
Job that prints while it runs. Its lines reach the block's log as they come; a path on the
server's PersistentVolumeClaim is shared with the Job and one on an emptyDir is not; a
Job that fails says why. Needs:

    kind create cluster --name mage-deploy-test
    MAGE_TEST_KIND_CLUSTER=mage-deploy-test pytest integration_tests/deploy

The test talks to that cluster only (a kubeconfig of its own), in a namespace it deletes.
"""
import os
import shutil
import subprocess
import textwrap
import time
import uuid
from unittest.mock import patch

import pytest

CLUSTER = os.getenv('MAGE_TEST_KIND_CLUSTER')
pytestmark = pytest.mark.skipif(
    not CLUSTER or shutil.which('kubectl') is None or shutil.which('kind') is None,
    reason='set MAGE_TEST_KIND_CLUSTER to a kind cluster made for the test',
)
NAMESPACE = f'mage-jobs-{uuid.uuid4().hex[:6]}'
IMAGE = 'busybox:1.36'

SERVER = textwrap.dedent(f'''
    apiVersion: v1
    kind: PersistentVolumeClaim
    metadata: {{name: mage-src, namespace: {NAMESPACE}}}
    spec:
      accessModes: [ReadWriteOnce]
      resources: {{requests: {{storage: 64Mi}}}}
    ---
    apiVersion: v1
    kind: Pod
    metadata: {{name: mage-server, namespace: {NAMESPACE}}}
    spec:
      containers:
        - name: mage-server
          image: {IMAGE}
          command: [sleep, "3600"]
          volumeMounts:
            - {{name: src, mountPath: /home/src}}
            - {{name: scratch, mountPath: /scratch}}
      volumes:
        - {{name: src, persistentVolumeClaim: {{claimName: mage-src}}}}
        - {{name: scratch, emptyDir: {{}}}}
''')


@pytest.fixture(scope='module')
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


class Lines:
    def __init__(self):
        self.lines = []

    def info(self, message, **kwargs):
        self.lines.append(message)


def manager(kubeconfig, name, logger):
    from kubernetes import config

    from mage_ai.services.k8s.job_manager import JobManager

    # This cluster's kubeconfig only, never the machine's current context. The patch
    # replaces the function on the kubernetes module itself: keep the original.
    original = config.load_kube_config

    def load_kube_config(*args, **kwargs):
        original(config_file=str(kubeconfig))

    def not_in_a_cluster(*args, **kwargs):
        raise config.ConfigException('not in a cluster')

    with patch.dict(os.environ, {'HOSTNAME': 'mage-server', 'KUBE_NAMESPACE': NAMESPACE}), \
            patch('mage_ai.services.k8s.job_manager.config.load_incluster_config',
                  not_in_a_cluster), \
            patch('mage_ai.services.k8s.job_manager.config.load_kube_config',
                  load_kube_config):
        jobs = JobManager(job_name=name, namespace=NAMESPACE, logger=logger)
    jobs.container_name = 'mage-server'
    return jobs


def test_a_jobs_log_reaches_the_block_log_while_it_runs(kubeconfig):
    from mage_ai.services.k8s.config import K8sExecutorConfig

    logger = Lines()
    jobs = manager(kubeconfig, f'heavy-{uuid.uuid4().hex[:6]}', logger)
    assert jobs.shares_path('/home/src/mage_data/demo') == (True, '')
    assert jobs.shares_path('/scratch/demo')[0] is False

    started = time.monotonic()
    jobs.run_job(
        ['sh', '-c', 'echo loading 1M rows; sleep 2; echo epoch 1 done; echo $((6 * 7))'],
        k8s_config=K8sExecutorConfig.load(config=dict(resources=dict(cpu='100m',
                                                                     memory='64Mi'))),
    )
    assert time.monotonic() - started < 240
    printed = [line for line in logger.lines if not line.startswith('Job ')]
    assert printed == ['loading 1M rows', 'epoch 1 done', '42']


def test_a_failing_job_logs_its_lines_and_says_why(kubeconfig):
    from mage_ai.services.k8s.config import K8sExecutorConfig

    logger = Lines()
    jobs = manager(kubeconfig, f'failing-{uuid.uuid4().hex[:6]}', logger)
    with pytest.raises(Exception, match=r'exit code 3'):
        jobs.run_job(['sh', '-c', 'echo about to fail; exit 3'],
                     k8s_config=K8sExecutorConfig.load(config={}))
    assert 'about to fail' in logger.lines

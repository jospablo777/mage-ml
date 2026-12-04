"""
docs/guides/pipelines/heavy-block-on-kubernetes.mdx as written: the page's project settings and
the block's in a real project, the executor the scheduler takes for the block, and a Job with
the resources it merges run on a kind cluster (a shell command stands in for `mage run`, as
the server image is not in the cluster). The page's GPU settings give the Job a GPU limit and
the GPU nodes. Needs MAGE_TEST_KIND_CLUSTER, as test_kubernetes_block_jobs.py.
"""
import re
import uuid
from pathlib import Path

import yaml

from integration_tests.deploy.test_kubernetes_block_jobs import (  # noqa: F401 (marker)
    Lines,
    manager,
    pytestmark,
)

PAGE = (Path(__file__).resolve().parents[2] / 'docs' / 'guides' / 'pipelines'
        / 'heavy-block-on-kubernetes.mdx')


def page_blocks():
    return {name: yaml.safe_load(body) for name, body in
            re.findall(r'```yaml ([\w.]+)\n(.*?)\n```', PAGE.read_text(), re.DOTALL)}


def test_the_tutorial_runs_as_written(kubeconfig, tmp_path):  # noqa: F811
    from mage_ai.data_preparation.executors.executor_factory import ExecutorFactory
    from mage_ai.data_preparation.models.block import Block
    from mage_ai.data_preparation.models.pipeline import Pipeline
    from mage_ai.settings.repo import set_repo_path

    blocks = page_blocks()
    assert set(blocks) == {'metadata.yaml', 'pipeline.yaml', 'gpu.yaml'}
    project = tmp_path / 'k8s_demo'
    project.mkdir()
    (project / 'metadata.yaml').write_text(yaml.safe_dump(dict(
        project_type='standalone', **blocks['metadata.yaml'])))
    set_repo_path(str(project))
    pipeline = Pipeline.create('training', repo_path=str(project))
    [settings] = blocks['pipeline.yaml']['blocks']
    block = Block.create(settings['uuid'], settings['type'], str(project), pipeline=pipeline)
    path = Path(pipeline.config_path)
    config = yaml.safe_load(path.read_text())
    for entry in config['blocks']:
        if entry['uuid'] == settings['uuid']:
            entry.update(settings)
    path.write_text(yaml.safe_dump(config))
    pipeline = Pipeline.get(pipeline.uuid, repo_path=str(project))
    executor = ExecutorFactory.get_block_executor(pipeline, block.uuid)
    assert type(executor).__name__ == 'K8sBlockExecutor'
    # The block's resources win over the project's.
    resources = executor.executor_config.pod_config.containers[0].resources
    assert resources.requests == {'cpu': '1', 'memory': '512Mi'}
    assert resources.limits == {'cpu': '1', 'memory': '512Mi'}

    logger = Lines()
    jobs = manager(kubeconfig, f'train-{uuid.uuid4().hex[:6]}', logger)
    # The Job as sent: the manager deletes it once it has ended.
    sent, create = [], jobs.create_job
    jobs.create_job = lambda job: (sent.append(job), create(job))[1]
    jobs.run_job(['sh', '-c', 'echo fitting; echo loss 0.12'],
                 k8s_config=executor.executor_config)
    assert any(line.startswith('Job created.') for line in logger.lines), logger.lines
    assert [line for line in logger.lines if not line.startswith('Job ')] == [
        'fitting', 'loss 0.12']
    [job] = sent
    sized = job.spec.template.spec.containers[0].resources
    assert (sized.requests, sized.limits) == ({'cpu': '1', 'memory': '512Mi'},) * 2


def test_the_pages_gpu_settings_ask_for_a_gpu_on_the_gpu_nodes():
    from mage_ai.services.k8s.config import K8sExecutorConfig

    config = K8sExecutorConfig.load(config=page_blocks()['gpu.yaml']['k8s_executor_config'])
    pod = config.pod_config
    limits = pod.containers[0].resources.limits
    assert limits['nvidia.com/gpu'] == '1' and limits['memory'] == '16Gi'
    assert pod.node_selector == {'accelerator': 'nvidia-l4'}
    assert [t.key for t in pod.tolerations] == ['nvidia.com/gpu']

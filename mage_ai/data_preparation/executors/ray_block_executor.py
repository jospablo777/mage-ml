"""
A block that runs on a Ray cluster (HEAVY_BLOCKS.md): `executor_type: ray`. The project goes
to Ray as a zip, the block runs there with `mage run ... --block-uuid`, reporting its block
run to MageML's database as a Kubernetes Job does, and its printed lines come back into the
block's log while it runs. Cancelling the block run stops the Ray job.

    ray_executor_config:                  # metadata.yaml; a block's executor_config overrides
      address: http://ray-head:8265       # the dashboard; RAY_ADDRESS otherwise
      resources: {cpu: 8, memory: 32Gi, gpu: 1}
      runtime_env: {pip: [xgboost]}       # merged into the job's runtime_env
      env: [AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY]   # variables passed from the server
      headers_env: RAY_DASHBOARD_TOKEN    # optional: sent as Authorization: Bearer <value>
      database_url_env: RAY_DATABASE_URL  # optional: MageML's database as Ray reaches it
      poll_seconds: 2

The Ray workers need mage-ml installed (the cluster's image, or runtime_env.pip), a database
they can reach (PostgreSQL or MySQL, not SQLite) and, for blocks with blocks after them,
the variables directory on object storage.
"""
import json
import os
import re
import shlex
import time
import uuid
from typing import Dict

from mage_ai.data_preparation.executors.block_executor import BlockExecutor
from mage_ai.orchestration.constants import DATABASE_CONNECTION_URL_ENV_VAR
from mage_ai.services.ray.jobs import TERMINAL, RayError, RayJobs, package
from mage_ai.shared.hash import merge_dict
from mage_ai.shared.processes import sigterm_raises

# A line of `mage run`'s logger on the Ray side: LEVEL:logger:{json with its message}.
_MAGE_LOG_LINE = re.compile(r'^(DEBUG|INFO|WARNING|ERROR|CRITICAL):[^{]*:(\{.*\})\s*$')


def remote_line(line: str):
    """(level, message) of a line the Ray job printed: a MageML log line unwrapped to its
    message, any other line as it is."""
    match = _MAGE_LOG_LINE.match(line)
    if match:
        try:
            record = json.loads(match.group(2))
        except ValueError:
            record = None
        if isinstance(record, dict) and 'message' in record:
            return str(record.get('level') or match.group(1)).lower(), str(record['message'])
    return 'info', line


CONFIG_KEYS = {'address', 'resources', 'runtime_env', 'env', 'headers_env', 'poll_seconds',
               'database_url_env'}


class RayBlockExecutor(BlockExecutor):
    RETRYABLE = False

    def __init__(self, pipeline, block_uuid: str, execution_partition: str = None, **kwargs):
        super().__init__(pipeline, block_uuid, execution_partition=execution_partition)
        self.config = merge_dict(
            getattr(self.pipeline.repo_config, 'ray_executor_config', None) or {},
            self.block.executor_config or {},
        )

    def _settings(self) -> Dict:
        unknown = set(self.config) - CONFIG_KEYS
        if unknown:
            raise RayError(f'ray_executor_config takes {", ".join(sorted(CONFIG_KEYS))}, not '
                           f'{", ".join(sorted(unknown))}.')
        return self.config

    def _check_remote_side(self) -> str:
        """The database URL the job reports to; RayError when Ray could not use it all."""
        from mage_ai.orchestration.db import db_connection_url

        url = os.getenv(DATABASE_CONNECTION_URL_ENV_VAR) or db_connection_url or ''
        if not url or url.startswith('sqlite'):
            raise RayError(
                f'Block {self.block.uuid} runs on Ray, which reports its block run to MageML\'s '
                'database: this server uses SQLite, which Ray workers cannot reach. Use '
                'PostgreSQL or MySQL (MAGE_DATABASE_CONNECTION_URL).'
            )
        # The same database under the address Ray's network has for it (a host name inside
        # a cluster, not the server's 127.0.0.1).
        named = self.config.get('database_url_env')
        if named:
            if not os.getenv(named):
                raise RayError(f'ray_executor_config.database_url_env names {named}, which is '
                               'not set.')
            url = os.environ[named]
        if self.block.downstream_blocks:
            variables_dir = str(self.pipeline.remote_variables_dir or '')
            if '://' not in variables_dir:
                raise RayError(
                    f'Block {self.block.uuid} runs on Ray, but the blocks after it could not '
                    'read its output: Ray workers share no folder with this server. Set '
                    'remote_variables_dir to object storage (s3://, gs://) in the project\'s '
                    'metadata.yaml.'
                )
        return url

    def _execute(self, block_run_id: int = None, global_vars: Dict = None,
                 pipeline_run_id: int = None, **kwargs) -> None:
        settings = self._settings()
        database_url = self._check_remote_side()
        headers = {}
        if settings.get('headers_env') and os.getenv(settings['headers_env']):
            headers['Authorization'] = f'Bearer {os.environ[settings["headers_env"]]}'
        jobs = RayJobs(settings.get('address') or os.getenv('RAY_ADDRESS'), headers=headers)

        repo_path = self.pipeline.repo_config.repo_path
        data, digest = package(repo_path)
        working_dir = jobs.upload(data, digest)
        command = self._run_commands(block_run_id=block_run_id, global_vars=global_vars,
                                     pipeline_run_id=pipeline_run_id, **kwargs)
        # The server's image runs `/app/run_app.sh mage run <repo path> ...`; on Ray, the
        # project is the working directory's folder of the same name.
        arguments = command[command.index('run') + 2:]
        entrypoint = shlex.join(['mage', 'run', os.path.basename(repo_path.rstrip('/'))]
                                + arguments)
        runtime_env = dict(settings.get('runtime_env') or {})
        env_vars = dict(runtime_env.get('env_vars') or {})
        env_vars[DATABASE_CONNECTION_URL_ENV_VAR] = database_url
        for name in settings.get('env') or []:
            if os.getenv(name) is not None:
                env_vars[name] = os.environ[name]
        runtime_env.update(working_dir=working_dir, env_vars=env_vars)
        submission_id = f'mage-{block_run_id or "block"}-{uuid.uuid4().hex[:10]}'
        jobs.submit(entrypoint, runtime_env, submission_id, resources=settings.get('resources'),
                    metadata=dict(pipeline=self.pipeline.uuid, block=self.block.uuid,
                                  block_run_id=str(block_run_id or '')))
        self.logger.info(f'Ray job {submission_id} submitted to {jobs.address}.',
                         **self.build_tags(**kwargs))
        self._wait(jobs, submission_id, float(settings.get('poll_seconds') or 2), kwargs)

    def _wait(self, jobs: RayJobs, submission_id: str, poll_seconds: float, kwargs) -> None:
        printed = 0
        status = {}

        def follow():
            nonlocal printed
            try:
                text = jobs.logs(submission_id)
            except RayError:
                return
            new, printed = text[printed:], len(text)
            for line in new.splitlines():
                level, message = remote_line(line)
                log = self.logger.error if level in ('error', 'critical') else \
                    self.logger.warning if level == 'warning' else self.logger.info
                log(message, **self.build_tags(**kwargs))

        try:
            with sigterm_raises():
                while True:
                    status = jobs.status(submission_id)
                    follow()
                    if status.get('status') in TERMINAL:
                        break
                    time.sleep(poll_seconds)
        except BaseException:
            # A cancelled or timed-out block run: the Ray job would go on, unseen.
            jobs.stop(submission_id)
            raise
        if status.get('status') != 'SUCCEEDED':
            raise RayError(f'Ray job {submission_id} {str(status.get("status")).lower()}'
                           + (f': {status["message"]}' if status.get('message') else ''))

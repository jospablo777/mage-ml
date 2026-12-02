import json
import os
import sys
import threading
from dataclasses import dataclass
from typing import Dict, List

from mage_ai.api.cli_jobs import CliJob
from mage_ai.api.errors import ApiError
from mage_ai.api.resources.GenericResource import GenericResource
from mage_ai.settings.repo import get_repo_path


@dataclass
class _Verification(CliJob):
    pipeline_uuid: str = ''
    exact: bool = False


_lock = threading.Lock()
_verifications: Dict[str, _Verification] = {}


def verification_command(
    repo_path: str, pipeline_uuid: str, report_path: str, variables: Dict, exact: bool,
) -> List[str]:
    command = [
        sys.executable, '-m', 'mage_ai.cli.main', 'verify-fusion',
        repo_path, pipeline_uuid, '--yes', '--report', report_path,
    ]
    if variables:
        command += ['--runtime-vars', json.dumps(variables)]
    if exact:
        command.append('--exact')
    return command


class FusionVerificationResource(GenericResource):
    """
    Verify fusion from the pipeline settings: POST /api/fusion_verifications starts
    `mage verify-fusion` for a pipeline in its own process (it replaces the job manager,
    so it cannot run inside the server), GET /api/fusion_verifications/<pipeline uuid>
    returns its log and, when it ends, the report; DELETE stops it.
    """

    @classmethod
    async def create(cls, payload: Dict, user, **kwargs) -> 'FusionVerificationResource':
        from mage_ai.data_preparation.models.pipeline import Pipeline

        pipeline_uuid = payload.get('pipeline_uuid')
        repo_path = get_repo_path(user=user)
        if not isinstance(pipeline_uuid, str) or not Pipeline.get(
            pipeline_uuid, repo_path=repo_path, check_if_exists=True,
        ):
            raise ApiError(dict(code=404, message='The pipeline does not exist.'))
        variables = payload.get('variables') or {}
        if not isinstance(variables, dict):
            raise ApiError(dict(code=400, message='variables must be an object.'))
        with _lock:
            current = _verifications.get(pipeline_uuid)
            if current is not None and current.running():
                raise ApiError(dict(
                    code=409, message='A verification of this pipeline is already running.',
                ))
            if current is not None:
                # One verification per pipeline is kept, for its log and report.
                current.remove()
            exact = bool(payload.get('exact'))
            verification = _Verification.start(
                lambda report_path: verification_command(
                    repo_path, pipeline_uuid, report_path, variables, exact,
                ),
                'mage_verify_fusion_',
                cwd=os.path.dirname(repo_path),
                exact=exact,
                pipeline_uuid=pipeline_uuid,
            )
            _verifications[pipeline_uuid] = verification
        return cls(cls._present(verification), user, **kwargs)

    @classmethod
    async def member(cls, pk, user, **kwargs) -> 'FusionVerificationResource':
        verification = _verifications.get(pk)
        if verification is None:
            return cls(dict(id=pk, pipeline_uuid=pk, status='none'), user, **kwargs)
        return cls(cls._present(verification), user, **kwargs)

    async def delete(self, **kwargs):
        verification = _verifications.get(self.model.get('pipeline_uuid'))
        if verification is not None:
            verification.stop()

    @classmethod
    def _present(cls, verification: _Verification) -> Dict:
        return dict(
            verification.state(),
            exact=verification.exact,
            id=verification.pipeline_uuid,
            pipeline_uuid=verification.pipeline_uuid,
        )

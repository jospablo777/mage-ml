from typing import Dict

from mage_ai.api.errors import ApiError
from mage_ai.api.resources.GenericResource import GenericResource
from mage_ai.settings.repo import get_repo_path


class PythonWorkerCombinationResource(GenericResource):
    """
    POST /api/python_worker_combinations with {workers: [a, b]}: whether those Python
    workers can run as one environment (environments.combine_check): same, changes,
    conflict, kept_apart or unchecked, with each worker's size and the bytes combining
    saves. Answers are kept by the workers' locks; a new question resolves with uv.

    With pipeline_uuid, also merge: whether that pipeline's runs use the workers as one
    environment (environments/merges.py describe), starting the check and build of any
    group not checked yet; refresh: true checks again now (the "Check now" action).
    """

    @classmethod
    async def create(cls, payload: Dict, user, **kwargs) -> 'PythonWorkerCombinationResource':
        import asyncio

        from mage_ai.data_preparation import environments

        workers = payload.get('workers')
        if not isinstance(workers, list) or not all(isinstance(w, str) for w in workers):
            raise ApiError(dict(code=400, message='Name the Python workers to combine.'))
        try:
            # uv resolves outside the server's event loop.
            result = await asyncio.to_thread(
                environments.combine_check, get_repo_path(user=user), workers,
            )
        except environments.PipelineEnvironmentError as error:
            raise ApiError(dict(code=400, message=str(error)))
        pipeline_uuid = payload.get('pipeline_uuid')
        if pipeline_uuid:
            result['merge'] = await asyncio.to_thread(
                cls._merge_state, get_repo_path(user=user), pipeline_uuid,
                bool(payload.get('refresh')),
            )
        return cls(dict(result, id='+'.join(result['workers'])), user, **kwargs)

    @staticmethod
    def _merge_state(repo_path: str, pipeline_uuid: str, refresh: bool) -> Dict:
        from mage_ai.data_preparation.environments import merges
        from mage_ai.data_preparation.models.pipeline import Pipeline

        pipeline = Pipeline.get(pipeline_uuid, repo_path=repo_path)
        if refresh:
            for key in [merges.group_key(g) for g in
                        merges.candidate_groups(merges.pipeline_workers(pipeline))]:
                merges.forget(key)
        # Not checked yet (or asked to check again): checked and built in the server's
        # background, so the state below says "preparing" truthfully.
        merges.refresh(pipeline)
        return merges.describe(pipeline)

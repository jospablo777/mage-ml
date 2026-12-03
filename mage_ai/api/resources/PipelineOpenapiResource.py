from mage_ai.api.errors import ApiError
from mage_ai.api.resources.GenericResource import GenericResource
from mage_ai.settings.repo import get_repo_path


class PipelineOpenapiResource(GenericResource):
    """
    GET /api/pipeline_openapis/<pipeline uuid>: an OpenAPI 3.1 description of the
    pipeline's API triggers, their variables typed as the pipeline declares them
    (orchestration/run_variables.py), under `document`. Tokens are not in it.
    """

    @classmethod
    async def member(cls, pk, user, **kwargs) -> 'PipelineOpenapiResource':
        from mage_ai.data_preparation.models.pipeline import Pipeline
        from mage_ai.orchestration.db.models.schedules import PipelineSchedule
        from mage_ai.orchestration.run_variables import RunVariableError, openapi
        from mage_ai.settings.server import REQUESTS_BASE_PATH

        repo_path = get_repo_path(user=user)
        if not isinstance(pk, str) or not Pipeline.get(
            pk, repo_path=repo_path, check_if_exists=True,
        ):
            raise ApiError(dict(code=404, message='The pipeline does not exist.'))
        pipeline = Pipeline.get(pk, repo_path=repo_path)
        schedules = PipelineSchedule.query.filter(
            PipelineSchedule.pipeline_uuid == pipeline.uuid,
        ).order_by(PipelineSchedule.id).all()
        base = '/' + (REQUESTS_BASE_PATH or '').strip('/')
        try:
            document = openapi(pipeline, schedules, server_url=base)
        except RunVariableError as error:
            raise ApiError(dict(code=400, message=str(error)))
        return cls(dict(id=pipeline.uuid, pipeline_uuid=pipeline.uuid, document=document),
                   user, **kwargs)

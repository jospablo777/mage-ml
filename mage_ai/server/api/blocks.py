from mage_ai.api.errors import ApiError
from mage_ai.data_preparation.models.errors import PipelineNotFoundError
from mage_ai.data_preparation.models.pipeline import Pipeline
from mage_ai.server.api.base import BaseHandler, SignedInMixin, may_view_pipeline
from mage_ai.settings.repo import get_repo_path


class ApiPipelineBlockAnalysisHandler(SignedInMixin, BaseHandler):
    def get(self, pipeline_uuid, block_uuid):
        from mage_ai import settings

        if not may_view_pipeline(
            getattr(self.request, 'current_user', None), pipeline_uuid,
            settings.REQUIRE_USER_AUTHENTICATION,
        ):
            self.set_status(403)
            self.write(dict(error=dict(code=403, message='You may not read this pipeline.')))
            return
        # A pipeline or block that is not there answered 500 with the traceback, and the
        # pipeline's error named the server's repository path.
        try:
            pipeline = Pipeline.get(
                pipeline_uuid,
                repo_path=get_repo_path(user=getattr(self.request, 'current_user', None)),
            )
        except PipelineNotFoundError:
            raise ApiError(dict(
                ApiError.RESOURCE_NOT_FOUND, message=f'Pipeline {pipeline_uuid} does not exist.',
            ))
        block = pipeline.get_block(block_uuid)
        if block is None:
            raise ApiError(dict(
                ApiError.RESOURCE_NOT_FOUND,
                message=f'Block {block_uuid} does not exist in pipeline {pipeline_uuid}.',
            ))
        from mage_ai.data_preparation import column_tags

        user = getattr(self.request, 'current_user', None)
        try:
            masked = column_tags.masked_for_request(
                get_repo_path(user=user), pipeline_uuid, block.uuid, user,
            )
        except ApiError as error:
            self.set_status(400)
            self.write(dict(error=dict(code=400, message=error.message)))
            return
        analyses = [column_tags.mask_analysis(a, masked) for a in block.get_analyses()]
        self.write(dict(analyses=analyses))

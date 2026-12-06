from typing import Dict

from mage_ai.api.errors import ApiError
from mage_ai.api.resources.GenericResource import GenericResource
from mage_ai.api.resources.PromotionResource import _repo, actor, refused


class PromotionRequestResource(GenericResource):
    """
    Promoting from this project (orchestration/promotions.py): GET /api/promotion_requests
    lists the environments of environments.yaml (without their secrets); POST with
    pipeline_uuid, environment and a note sends the pipeline there and returns the
    promotion the environment made.
    """

    @classmethod
    def collection(cls, query, meta, user, **kwargs):
        from mage_ai.orchestration import promotions

        try:
            found = promotions.describe_environments(_repo(user))
        except promotions.PromotionError as error:
            raise refused(error)
        return cls.build_result_set(found, user, **kwargs)

    @classmethod
    def create(cls, payload: Dict, user, **kwargs) -> 'PromotionRequestResource':
        from mage_ai.orchestration import promotions

        pipeline_uuid = payload.get('pipeline_uuid')
        environment = payload.get('environment')
        if not isinstance(pipeline_uuid, str) or not isinstance(environment, str):
            raise ApiError(dict(ApiError.RESOURCE_INVALID,
                                message='pipeline_uuid and environment are required.'))
        try:
            promotion = promotions.propose(_repo(user), pipeline_uuid, environment,
                                           actor(user), payload.get('note') or '')
        except promotions.PromotionError as error:
            raise refused(error)
        return cls(dict(environment=environment, pipeline_uuid=pipeline_uuid,
                        promotion=promotion), user, **kwargs)

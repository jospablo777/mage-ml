from typing import Dict

from mage_ai.api.errors import ApiError
from mage_ai.api.resources.GenericResource import GenericResource

# A promotion's state forbids the decision (409); anything else is a bad request (400).
CONFLICTS = ('not pending', 'changed since', 'roll that one back', 'edited since',
             'only an applied')


def actor(user) -> str:
    return getattr(user, 'email', None) or getattr(user, 'username', None) or 'unknown user'


def refused(error) -> ApiError:
    message = str(error)
    code = 409 if any(c in message for c in CONFLICTS) else 400
    return ApiError(dict(code=code, message=message,
                         type='conflict' if code == 409 else 'record_invalid'))


def _repo(user) -> str:
    from mage_ai.settings.repo import get_repo_path

    return get_repo_path(user=user)


def _listed(promotion: Dict) -> Dict:
    return {k: v for k, v in promotion.items() if k not in ('diff_base', 'files')}


class PromotionResource(GenericResource):
    """
    Promotions received by this project (orchestration/promotions.py): GET /api/promotions
    lists them (pipeline_uuid filters), GET /api/promotions/<id> has each file's diff, POST
    /api/promotions receives a bundle (base64) from another environment, PUT
    /api/promotions/<id> decides with decision approve, reject or rollback and a comment.
    """

    @classmethod
    def collection(cls, query, meta, user, **kwargs):
        from mage_ai.orchestration import promotions

        pipeline_uuid = ((query or {}).get('pipeline_uuid') or [None])[0]
        return cls.build_result_set(
            [_listed(p) for p in promotions.list_promotions(_repo(user), pipeline_uuid)],
            user, **kwargs,
        )

    @classmethod
    def member(cls, pk, user, **kwargs):
        from mage_ai.orchestration import promotions

        try:
            promotion = promotions.load(_repo(user), str(pk))
        except promotions.PromotionError as error:
            raise ApiError(dict(ApiError.RESOURCE_NOT_FOUND, message=str(error)))
        return cls(promotion, user, **kwargs)

    @classmethod
    def create(cls, payload: Dict, user, **kwargs) -> 'PromotionResource':
        import base64
        import binascii

        from mage_ai.orchestration import promotions

        text = payload.get('bundle')
        if not isinstance(text, str) or not text:
            raise ApiError(dict(ApiError.RESOURCE_INVALID,
                                message='bundle (a base64 zip) is required.'))
        try:
            bundle = base64.b64decode(text, validate=True)
        except (binascii.Error, ValueError):
            raise ApiError(dict(ApiError.RESOURCE_INVALID, message='bundle is not base64.'))
        try:
            promotion = promotions.receive(_repo(user), bundle, received_by=actor(user))
        except promotions.PromotionError as error:
            raise refused(error)
        return cls(promotion, user, **kwargs)

    async def update(self, payload: Dict, **kwargs) -> None:
        from mage_ai.orchestration import promotions

        try:
            self.model = promotions.decide(
                _repo(self.current_user), self.model['id'], payload.get('decision'),
                actor(self.current_user), payload.get('comment') or '',
            )
        except promotions.PromotionError as error:
            raise refused(error)

    def diffs(self):
        from mage_ai.orchestration import promotions

        try:
            return promotions.diffs(_repo(self.current_user), self.model)
        except Exception as error:
            return [dict(path='', kind='error', diff=str(error), cut_lines=0)]

from typing import Dict

from mage_ai.api.errors import ApiError
from mage_ai.api.resources.GenericResource import GenericResource


def _repo(user) -> str:
    from mage_ai.settings.repo import get_repo_path

    return get_repo_path(user=user)


def _invalid(message: str) -> ApiError:
    return ApiError(dict(ApiError.RESOURCE_INVALID, message=message))


class DataShareResource(GenericResource):
    """
    Delta Sharing shares (data_preparation/sharing.py, shares.yaml), for the Shares page:
    GET /api/data_shares lists each share with its tables and recipients (tokens counted,
    never shown); PUT /api/data_shares/<share> with action `token` (recipient, days,
    endpoint) makes a recipient's token and answers its profile once, `revoke` (recipient)
    removes the recipient's tokens. Admins and owners only: a token grants data.
    """

    payload_types = dict(action=str, days=int, endpoint=str, recipient=str)

    @classmethod
    def collection(cls, query, meta, user, **kwargs):
        from mage_ai.data_preparation import sharing

        try:
            found = sharing.overview(_repo(user))
        except sharing.SharingError as error:
            raise _invalid(f'shares.yaml: {error}')
        return cls.build_result_set(found, user, **kwargs)

    @classmethod
    def member(cls, pk, user, **kwargs):
        from mage_ai.data_preparation import sharing

        try:
            found = next((s for s in sharing.overview(_repo(user)) if s['name'] == pk), None)
        except sharing.SharingError as error:
            raise _invalid(f'shares.yaml: {error}')
        if found is None:
            raise ApiError(dict(ApiError.RESOURCE_NOT_FOUND,
                                message=f'No share {pk} in shares.yaml.'))
        return cls(found, user, **kwargs)

    def update(self, payload: Dict, **kwargs):
        from mage_ai.data_preparation import sharing

        repo = _repo(self.current_user)
        share_name = self.model['name']
        action = payload.get('action')
        recipient = payload.get('recipient')
        if action not in ('token', 'revoke'):
            raise _invalid('action is token or revoke.')
        if not recipient:
            raise _invalid('Name the recipient.')
        try:
            if action == 'revoke':
                result = dict(revoked=sharing.revoke(repo, share_name, recipient))
            else:
                endpoint = payload.get('endpoint')
                if endpoint is not None and not (
                    endpoint.startswith('https://') or endpoint.startswith('http://')
                ):
                    raise _invalid('endpoint is the http(s) address recipients reach, '
                                   'ending in /delta-sharing.')
                days = payload.get('days')
                profile = sharing.issue_token(
                    repo, share_name, recipient,
                    days=sharing.DEFAULT_TOKEN_DAYS if days is None else days,
                    endpoint=endpoint,
                )
                result = dict(profile=profile)
        except sharing.SharingError as error:
            raise _invalid(str(error))
        found = next((s for s in sharing.overview(repo) if s['name'] == share_name),
                     self.model)
        self.model = dict(found, result=dict(action=action, recipient=recipient, **result))
        return self

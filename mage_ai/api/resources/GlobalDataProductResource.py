from mage_ai.api.errors import ApiError
from mage_ai.api.resources.GenericResource import GenericResource
from mage_ai.api.utils import project_folder
from mage_ai.data_preparation.models.global_data_product import GlobalDataProduct
from mage_ai.settings.repo import get_repo_path
from mage_ai.shared.hash import ignore_keys
from mage_ai.shared.utils import clean_name


def _saved_in(payload, user, current: str = None) -> str:
    """
    The project folder a product is saved in: its own, or one of the server's projects a
    request names. A request's repo_path wrote global_data_products.yaml and a .mage folder
    into any folder the server can write (Linux campaign, L-124).
    """
    import os

    from mage_ai.settings.platform.constants import project_platform_activated
    from mage_ai.settings.platform.utils import full_paths_for_all_projects

    own = current or get_repo_path(user=user)
    path = project_folder(payload.get('repo_path'))
    if path is None:
        return own
    projects = {os.path.normpath(own)}
    if project_platform_activated():
        projects.update(os.path.normpath(p) for p in full_paths_for_all_projects() if p)
    if path not in projects:
        error = ApiError.RESOURCE_INVALID.copy()
        error.update(dict(message='repo_path is the folder of one of the projects.'))
        raise ApiError(error)
    return path


class GlobalDataProductResource(GenericResource):
    @classmethod
    def collection(self, query, meta, user, **kwargs):
        repo_path = query.get('repo_path', [None])
        if repo_path:
            repo_path = project_folder(repo_path[0])

        current_project = query.get('current_project', [False])
        if current_project:
            current_project = current_project[0]

        if current_project:
            repo_path = get_repo_path(user=user)

        return self.build_result_set(
            sorted(GlobalDataProduct.load_all(repo_path), key=lambda x: x.uuid),
            user,
            **kwargs,
        )

    @classmethod
    def create(self, payload, user, **kwargs):
        repo_path = _saved_in(payload, user)
        uuid = payload.get('uuid')
        if not isinstance(uuid, str) or not uuid.strip():
            # Saved without one, a product named null broke every create after it.
            error = ApiError.RESOURCE_INVALID.copy()
            error.update(dict(message='A global data product needs a uuid, its name.'))
            raise ApiError(error)
        # The name the model saves it under: checked as typed, "Sales Daily" replaced an
        # existing sales_daily.
        uuid = clean_name(uuid)
        if GlobalDataProduct.get(uuid, repo_path):
            error = ApiError.RESOURCE_INVALID.copy()
            error.update(
                dict(message=f'A global data product with UUID {uuid} already exists.')
            )
            raise ApiError(error)

        model = GlobalDataProduct(
            uuid,
            repo_path=repo_path,
            **ignore_keys(payload, ['uuid', 'repo_path']),
        )
        model.save()

        return self(model, user, **kwargs)

    @classmethod
    def member(self, pk, user, **kwargs):
        query = kwargs.get('query', {})
        project = query.get('project', [None])
        if project:
            project = project[0]
        repo_path = get_repo_path(user=user)
        if project:
            # The project's folder, as the model finds it, inside the server's.
            from mage_ai.shared.path_fixer import add_absolute_path

            repo_path = project_folder(add_absolute_path(project), 'project')
        return self(
            GlobalDataProduct.get(pk, repo_path=repo_path),
            user,
            **kwargs,
        )

    def delete(self, **kwargs):
        self.model.delete()

    def update(self, payload, **kwargs):
        repo_path = _saved_in(payload, self.current_user,
                              self.model.repo_path if self.model else None)
        payload = dict(payload, repo_path=repo_path)
        uuid = payload.get('uuid')
        if (
            self.model
            and self.model.uuid != uuid
            and GlobalDataProduct.get(uuid, repo_path)
        ):
            error = ApiError.RESOURCE_INVALID.copy()
            error.update(
                dict(message=f'A global data product with UUID {uuid} already exists.')
            )
            raise ApiError(error)

        if self.model:
            self.model.update(payload)
        else:
            self.model = self.create(payload, self.current_user, **kwargs).model

from typing import Dict

from mage_ai.api.errors import ApiError
from mage_ai.services.spark.api.base import BaseAPI
from mage_ai.services.spark.api.service import API
from mage_ai.services.spark.models.applications import Application


class SparkApplicationChild:
    @classmethod
    def build_api(self) -> BaseAPI:
        return API.build()

    @classmethod
    def parent_of(self, kwargs: Dict, parent: str, resource: str):
        """The parent a resource is read under; asked without one, an error that says so."""
        parent_model = kwargs.get('parent_model')
        if parent_model is None:
            error = ApiError(ApiError.RESOURCE_INVALID)
            error.message = f'{resource} are read under a {parent}: /api/{parent}s/<id>/{resource}.'
            raise error
        return parent_model

    @classmethod
    async def get_application_id(self, **kwargs) -> str:
        application_id = None
        parent_model = kwargs.get('parent_model')
        if parent_model and isinstance(parent_model, Application):
            application_id = parent_model.calculated_id()
        else:
            models = await self.build_api().applications()
            if models and len(models) >= 1:
                application_id = models[0].calculated_id()

        if not application_id:
            error = ApiError(ApiError.RESOURCE_NOT_FOUND)
            error.message = \
                'No application found, cannot retrieve stages without an application specified.'
            raise error

        return application_id

    @classmethod
    def application_calculated_id_from_query(self, query: Dict = None) -> str:
        if not query:
            return None

        application_id = query.get('application_id', [])
        if application_id:
            application_id = application_id[0]

        if application_id:
            application_id = Application.load(id=application_id).calculated_id()

        return application_id

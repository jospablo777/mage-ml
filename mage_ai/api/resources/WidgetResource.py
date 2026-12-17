import asyncio
from typing import Dict, List

from mage_ai.api.errors import ApiError
from mage_ai.api.resources.GenericResource import GenericResource
from mage_ai.api.resources.shared.parents import parent_of
from mage_ai.data_preparation.models import pipeline_changes
from mage_ai.data_preparation.models.constants import BlockType
from mage_ai.data_preparation.models.widget import Widget
from mage_ai.orchestration.db import safe_db_query
from mage_ai.settings.repo import get_repo_path


class WidgetResource(GenericResource):
    create_under = ('pipelines',)
    # Listed under a pipeline only: under another parent the policy read it as one, a
    # 500 with sign-in on (L-160).
    collection_parents = ('pipelines',)
    create_requires = (('name', 'uuid'),)
    # As blocks declare theirs: a configuration that was text, a null name, a list of
    # blocks with a number in it answered 500 (Linux campaign, L-155).
    payload_nonempty = ('configuration', 'name')
    payload_types = dict(
        configuration=dict,
        downstream_blocks=List[str],
        name=str,
        upstream_blocks=List[str],
    )
    @classmethod
    @safe_db_query
    async def collection(self, query, meta, user, **kwargs):
        pipeline = parent_of(kwargs, 'widgets', 'pipelines')

        include_outputs = query.get('include_outputs', [True])
        if include_outputs:
            include_outputs = include_outputs[0]

        collection = await asyncio.gather(
            *[widget.to_dict_async(
                include_content=True,
                include_outputs=include_outputs,
              ) for widget in pipeline.widgets_by_uuid.values()]
        )

        return self.build_result_set(
            collection,
            user,
            **kwargs,
        )

    @classmethod
    @safe_db_query
    async def create(self, payload: Dict, user, **kwargs) -> 'WidgetResource':
        pipeline = parent_of(kwargs, 'widgets', 'pipelines')
        # Added to the pipeline as saved, one change at a time (I-933).
        async with pipeline_changes.changing_async(pipeline.repo_path) as fresh:
            if fresh:
                pipeline._reload_if_saved_by_another()
            return await self._create_widget(pipeline, payload, user, **kwargs)

    @classmethod
    async def _create_widget(self, pipeline, payload: Dict, user, **kwargs) -> 'WidgetResource':
        # Widgets are charts: no type is a chart, another one is refused (it failed inside
        # with 'NoneType' object is not callable).
        widget_type = payload.get('type') or BlockType.CHART
        if widget_type != BlockType.CHART:
            raise ApiError(dict(
                ApiError.RESOURCE_INVALID,
                message=f'A widget is a chart, not {str(widget_type)[:40]!r}.',
            ))

        resource = Widget.create(
            payload.get('name') or payload.get('uuid'),
            widget_type,
            get_repo_path(user=user),
            config=payload.get('config'),
            language=payload.get('language'),
            pipeline=pipeline,
            priority=payload.get('priority'),
            upstream_block_uuids=payload.get('upstream_blocks', []),
        )

        if payload.get('content'):
            await resource.update_content_async(payload['content'], widget=True)

        if payload.get('configuration'):
            resource.configuration = payload['configuration']
            pipeline.save()

        return self(resource, user, **kwargs)

    @classmethod
    @safe_db_query
    async def member(self, pk, user, **kwargs):
        pipeline = parent_of(kwargs, 'widgets', 'pipelines')
        widget = pipeline.get_block(pk, widget=True)

        error = ApiError.RESOURCE_NOT_FOUND.copy()
        if widget is None:
            error.update(message=f'Widget {pk} does not exist in pipeline {pipeline.uuid}.')
            raise ApiError(error)

        return self(widget, user, **kwargs)

    def _repo_path(self) -> str:
        pipeline = self.parent_model() or getattr(self.model, 'pipeline', None)
        return pipeline.repo_path if pipeline is not None else get_repo_path()

    def _use_saved_pipeline(self) -> None:
        pipeline = self.parent_model()
        if pipeline is None or not pipeline._reload_if_saved_by_another():
            return
        current = pipeline.current_block(self.model, widget=True)
        if current is None:
            error = ApiError.RESOURCE_NOT_FOUND.copy()
            error.update(message=f'Widget {self.model.uuid} is no longer in pipeline '
                                 f'{pipeline.uuid}: another change removed it.')
            raise ApiError(error)
        self.model = current

    @safe_db_query
    async def delete(self, **kwargs):
        async with pipeline_changes.changing_async(self._repo_path()) as fresh:
            if fresh:
                self._use_saved_pipeline()
            self.model.delete()
        return self

    @safe_db_query
    async def update(self, payload, **kwargs):
        async with pipeline_changes.changing_async(self._repo_path()) as fresh:
            if fresh:
                self._use_saved_pipeline()
            self.model.update(payload)
            if payload.get('configuration'):
                self.model.configuration = payload['configuration']
                self.parent_model().save()
        return self

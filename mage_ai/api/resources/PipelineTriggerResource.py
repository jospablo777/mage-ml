from mage_ai.api.errors import ApiError
from mage_ai.api.resources.GenericResource import GenericResource
from mage_ai.api.resources.shared.parents import parent_of
from mage_ai.api.utils import record_id
from mage_ai.data_preparation.models.triggers import (
    Trigger,
    add_or_update_trigger_for_pipeline_and_persist,
    get_triggers_by_pipeline,
)
from mage_ai.orchestration.db import safe_db_query
from mage_ai.orchestration.db.models.schedules import PipelineSchedule
from mage_ai.settings.repo import get_repo_path
from mage_ai.settings.server import HIDE_API_TRIGGER_TOKEN


class PipelineTriggerResource(GenericResource):
    @classmethod
    @safe_db_query
    def collection(self, query, meta, user, **kwargs):
        parent_model = parent_of(kwargs, 'pipeline_triggers', 'pipelines')

        return self.build_result_set(
            get_triggers_by_pipeline(
                parent_model.uuid,
                repo_path=get_repo_path(context_data=kwargs.get('context_data'), user=user),
            ),
            user,
            **kwargs,
        )

    @classmethod
    @safe_db_query
    def create(self, payload, user, **kwargs):
        parent_model = parent_of(kwargs, 'pipeline_triggers', 'pipelines')
        error = dict(ApiError.RESOURCE_INVALID)

        pipeline_schedule_id = payload.get('pipeline_schedule_id')
        trigger_name = payload.get('name')
        if not pipeline_schedule_id and not trigger_name:
            error.update(dict(message='Pipeline schedule ID or trigger name is required.'))
            raise ApiError(error)

        trigger = None
        if pipeline_schedule_id:
            # A trigger of this pipeline: an id of none answered 500 on None, and another
            # pipeline's was written into this pipeline's triggers.yaml (Linux campaign,
            # L-151).
            pipeline_schedule = PipelineSchedule.get_by_id(
                record_id(pipeline_schedule_id, 'pipeline_schedule_id'))
            if pipeline_schedule is None or \
                    pipeline_schedule.pipeline_uuid != parent_model.uuid:
                raise ApiError(dict(
                    ApiError.RESOURCE_NOT_FOUND,
                    message=f'Pipeline {parent_model.uuid} has no trigger '
                            f'{pipeline_schedule_id}.',
                ))
            trigger = Trigger(
                description=pipeline_schedule.description,
                last_enabled_at=pipeline_schedule.last_enabled_at,
                name=pipeline_schedule.name,
                pipeline_uuid=pipeline_schedule.pipeline_uuid,
                schedule_interval=pipeline_schedule.schedule_interval,
                schedule_type=pipeline_schedule.schedule_type,
                settings=pipeline_schedule.settings,
                sla=pipeline_schedule.sla,
                start_time=pipeline_schedule.start_time,
                status=pipeline_schedule.status,
                variables=pipeline_schedule.variables,
            )
            if not HIDE_API_TRIGGER_TOKEN:
                trigger.token = pipeline_schedule.token
        else:
            trigger = Trigger(**payload)

        if not trigger:
            error.update(dict(message='Trigger failed to save or update.'))
            raise ApiError(error)

        add_or_update_trigger_for_pipeline_and_persist(trigger, parent_model.uuid)

        return self(trigger, user, **kwargs)

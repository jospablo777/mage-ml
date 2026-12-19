import hmac
import json
from datetime import datetime

from mage_ai.api.errors import ApiError
from mage_ai.data_preparation.models.pipeline import Pipeline
from mage_ai.data_preparation.models.triggers import ScheduleStatus, ScheduleType
from mage_ai.orchestration.db import safe_db_query
from mage_ai.orchestration.db.models.schedules import PipelineRun, PipelineSchedule
from mage_ai.orchestration.triggers.utils import (
    create_and_cancel_pipeline_run,
    create_and_start_pipeline_run,
)
from mage_ai.server.api.base import BaseHandler
from mage_ai.server.api.errors import UnauthenticatedRequestException
from mage_ai.shared.requests import get_bearer_auth_token_from_headers

# What an API trigger's caller may set on the run it starts.
RUN_KEYS = ('variables', 'execution_date')


class ApiTriggerPipelineHandler(BaseHandler):
    model_class = PipelineRun

    @safe_db_query
    def post(self, pipeline_schedule_id, token: str = None):
        # The route takes any word: text failed in int() and answered 500.
        if not str(pipeline_schedule_id).isdigit():
            raise ApiError(ApiError.RESOURCE_NOT_FOUND)
        pipeline_schedule = PipelineSchedule.get_by_id(int(pipeline_schedule_id))
        if not pipeline_schedule:
            raise ApiError(ApiError.RESOURCE_NOT_FOUND)

        if token is None:
            token = get_bearer_auth_token_from_headers(self.request.headers)

        if ScheduleType.API != pipeline_schedule.schedule_type:
            raise UnauthenticatedRequestException(
                'This endpoint is only supported for API trigger.',
            )
        if not pipeline_schedule.token:
            raise UnauthenticatedRequestException(
                'The token of the API trigger cannot be empty.',
            )

        if not hmac.compare_digest(str(pipeline_schedule.token), str(token or '')):
            raise UnauthenticatedRequestException(
                f'Invalid token for pipeline schedule ID {pipeline_schedule_id}.',
            )
        # A trigger turned off kept starting runs for any caller with its token, though the
        # docs say a disabled trigger does not run (L-260). One never enabled (the UI makes
        # API triggers inactive until enabled) is still called, as before.
        if (
            pipeline_schedule.status != ScheduleStatus.ACTIVE
            and pipeline_schedule.last_enabled_at is not None
        ):
            raise ApiError(dict(
                ApiError.UNAUTHORIZED_ACCESS,
                message=f'The API trigger {pipeline_schedule.name!r} is disabled: enable it '
                        'to start runs.',
            ))

        payload = {}
        if self.request.body:
            try:
                body = json.loads(self.request.body)
            except ValueError as error:
                raise ApiError(dict(
                    ApiError.RESOURCE_INVALID,
                    message=f'The request body is not JSON: {error}.',
                ))
            if isinstance(body, dict):
                run = body.get('pipeline_run') or {}
                if not isinstance(run, dict) or not isinstance(run.get('variables', {}), dict):
                    raise ApiError(dict(
                        ApiError.RESOURCE_INVALID,
                        message='pipeline_run must be an object, and its variables too.',
                    ))
                # Only what a caller may set: every other key reached PipelineRun.create, so
                # a caller with the token chose the run's id, status, backfill or metrics.
                payload = {k: v for k, v in run.items() if k in RUN_KEYS}
                payload['event_variables'] = {
                    k: v for k, v in body.items() if k != 'pipeline_run'
                }
            else:
                # Webhooks such as HubSpot's send a list; it failed with a 500. Blocks get
                # it as kwargs['body'] (upstream #5414).
                payload['event_variables'] = dict(body=body)
        if 'variables' not in payload:
            payload['variables'] = {}
        execution_date = payload.get('execution_date')
        if execution_date is not None:
            # Unchecked, it failed in datetime.fromisoformat when the run was made: the
            # caller got a 500 (L-262).
            try:
                if not isinstance(execution_date, str):
                    raise ValueError
                datetime.fromisoformat(execution_date.strip())
            except ValueError:
                raise ApiError(dict(
                    ApiError.RESOURCE_INVALID,
                    message=f'execution_date {execution_date!r} is not a date and time, '
                            'such as 2026-01-01T06:00:00Z.',
                ))
            payload['execution_date'] = execution_date.strip()

        pipeline = Pipeline.get(
            pipeline_schedule.pipeline_uuid, repo_path=pipeline_schedule.repo_path
        )
        # The trigger's "skip if the previous run is still running" applied to schedules
        # only: each call started a run (upstream PR 5961). A skipped call gets a cancelled
        # run, so the caller sees it was not run.
        from mage_ai.orchestration.run_variables import RunVariableError, check_run

        try:
            payload['variables'] = check_run(
                pipeline, pipeline_schedule.variables, payload['variables'],
            )
        except RunVariableError as error:
            raise ApiError(dict(ApiError.RESOURCE_INVALID, message=str(error)))

        if pipeline_schedule.get_settings().skip_if_previous_running and (
            pipeline_schedule.running_pipeline_run_count > 0
            or pipeline_schedule.initial_pipeline_runs
        ):
            pipeline_run = create_and_cancel_pipeline_run(
                pipeline,
                pipeline_schedule,
                payload,
                message='Skipped: the previous run of this trigger is still running.',
            )
        else:
            pipeline_run = create_and_start_pipeline_run(
                pipeline,
                pipeline_schedule,
                payload,
                should_schedule=False,
            )

        self.write(dict(pipeline_run=pipeline_run.to_dict()))

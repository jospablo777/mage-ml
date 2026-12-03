from mage_ai.api.errors import ApiError
from mage_ai.api.resources.GenericResource import GenericResource


class PipelineRunTimelineResource(GenericResource):
    """
    GET /api/pipeline_run_timelines/<pipeline run id>: the run's timeline
    (orchestration/run_timeline.py), each block run's time waiting, queued and running.
    """

    @classmethod
    async def member(cls, pk, user, **kwargs) -> 'PipelineRunTimelineResource':
        from mage_ai.data_preparation.models.pipeline import Pipeline
        from mage_ai.orchestration.db.models.schedules import PipelineRun
        from mage_ai.orchestration.run_timeline import timeline

        try:
            run_id = int(pk)
        except (TypeError, ValueError):
            raise ApiError(dict(code=404, message=f'Pipeline run {pk} does not exist.'))
        pipeline_run = PipelineRun.query.filter(PipelineRun.id == run_id).first()
        if pipeline_run is None:
            raise ApiError(dict(code=404, message=f'Pipeline run {pk} does not exist.'))
        try:
            pipeline = Pipeline.get(pipeline_run.pipeline_uuid,
                                    repo_path=pipeline_run.pipeline_schedule.repo_path)
        except Exception:
            # A deleted pipeline: its blocks' upstream blocks are unknown, the times are not.
            pipeline = None
        return cls(dict(timeline(pipeline_run, pipeline), id=pipeline_run.id), user, **kwargs)

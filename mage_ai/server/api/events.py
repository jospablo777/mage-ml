from mage_ai.api.errors import ApiError
from mage_ai.orchestration.db.models.schedules import EventMatcher, PipelineSchedule
from mage_ai.orchestration.triggers.event_trigger import EventTrigger

from .base import BaseDetailHandler, BaseHandler, EditorMixin


class ApiEventHandler(EditorMixin, BaseHandler):
    def post(self):
        payload = self.json_object(self.request.body or b'{}', 'The body')
        EventTrigger().run(payload)
        self.write(dict(event=payload))


class ApiEventMatcherDetailHandler(EditorMixin, BaseDetailHandler):
    model_class = EventMatcher

    def get(self, event_matcher_id):
        include_attributes = []
        if self.get_bool_argument('include_pipeline_schedules', False):
            include_attributes.append('pipeline_schedules')
        super().get(event_matcher_id, include_attributes=include_attributes)

    def put(self, event_matcher_id):
        event_matcher = self.get_model(event_matcher_id)
        # A matcher's own fields: the whole payload reached update(), any column too.
        payload = {
            k: v for k, v in self.get_payload().items()
            if k in ('event_type', 'name', 'pattern', 'pipeline_schedule_ids')
        }
        pipeline_schedule_ids = payload.pop('pipeline_schedule_ids', None)
        if pipeline_schedule_ids is not None:
            pipeline_schedules = PipelineSchedule.query.filter(
                PipelineSchedule.id.in_(pipeline_schedule_ids),
            ).all()
            payload['pipeline_schedules'] = pipeline_schedules
        event_matcher.update(**payload)
        self.write_model(event_matcher)

    def delete(self, event_matcher_id):
        super().delete(event_matcher_id)


class ApiEventMatcherListHandler(EditorMixin, BaseHandler):
    model_class = EventMatcher

    def get(self):
        event_matchers = EventMatcher.query.all()
        collection = [e.to_dict() for e in event_matchers]
        self.write(dict(event_matchers=collection))
        self.finish()

    def post(self):
        arr = self.json_object(self.request.body or b'{}', 'The body').get('event_matchers') or []
        if not isinstance(arr, list) or not all(isinstance(m, dict) for m in arr):
            raise ApiError(dict(ApiError.RESOURCE_INVALID, message=(
                'event_matchers in the body is a list of JSON objects.')))
        if len(arr) == 0:
            arr.append(self.get_payload())

        event_matchers = EventMatcher.upsert_batch(arr)

        if len(event_matchers) >= 2:
            self.write(dict(event_matchers=[em.to_dict() for em in event_matchers]))
        else:
            self.write(dict(event_matcher=event_matchers[0].to_dict()))

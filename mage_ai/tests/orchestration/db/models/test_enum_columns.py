"""
Enum columns refuse a value that is not among the enum's when it is written. SQLite stored any
text: a trigger created with schedule_type 'x' was saved, and every later read of the triggers
failed on it (I-894).
"""
from sqlalchemy.exc import StatementError

from mage_ai.data_preparation.models.triggers import ScheduleStatus, ScheduleType
from mage_ai.orchestration.db import db_connection
from mage_ai.orchestration.db.models.schedules import PipelineSchedule
from mage_ai.tests.base_test import DBTestCase


class EnumColumnsTest(DBTestCase):
    def schedule(self, **kwargs):
        return PipelineSchedule.create(name='enum', pipeline_uuid='enum_pipeline', **kwargs)

    def test_a_value_not_among_the_enum_is_refused_and_not_saved(self):
        before = PipelineSchedule.query.count()
        for fields in (
            dict(schedule_type='x'),
            dict(schedule_type=''),
            dict(status='paused'),
            dict(status='../../etc'),
        ):
            with self.subTest(fields=fields):
                with self.assertRaises(StatementError) as raised:
                    self.schedule(**fields)
                self.assertIsInstance(raised.exception.orig, LookupError)
                self.assertIn('is not among the defined enum values', str(raised.exception))
                db_connection.session.rollback()
        self.assertEqual(PipelineSchedule.query.count(), before)
        # Every trigger still reads.
        self.assertEqual(len([s.to_dict() for s in PipelineSchedule.query.all()]), before)

    def test_members_their_values_and_their_names_are_taken(self):
        for schedule_type, status in (
            (ScheduleType.TIME, ScheduleStatus.ACTIVE),
            ('time', 'inactive'),
            ('API', 'ACTIVE'),
        ):
            with self.subTest(schedule_type=schedule_type, status=status):
                saved = self.schedule(schedule_type=schedule_type, status=status)
                db_connection.session.expire(saved)
                self.assertIn(saved.schedule_type, (ScheduleType.TIME, ScheduleType.API))
                self.assertIn(saved.status, (ScheduleStatus.ACTIVE, ScheduleStatus.INACTIVE))
                saved.delete()

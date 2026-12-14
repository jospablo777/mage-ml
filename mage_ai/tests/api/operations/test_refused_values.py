"""
A value the database refuses in a write (a number out of range, text where a number goes, an
object where a column takes a scalar, a NUL character, a missing required value, a row a
foreign key does not find) is a 400 with the driver's first line, not a 500 with the
statement's traceback (Linux campaign, L-127). The errors are those PostgreSQL's driver
raised in the campaign's sweep; integration_tests/postgres/test_api_refused_values.py sends
the values themselves.
"""
from unittest.mock import patch

from sqlalchemy.exc import DataError, IntegrityError, ProgrammingError

from mage_ai.api.operations import constants
from mage_ai.api.resources.TagResource import TagResource
from mage_ai.tests.api.operations.test_base import BaseApiTestCase


class DriverError(Exception):
    def __init__(self, text, pgcode):
        super().__init__(text)
        self.pgcode = pgcode


def statement(kind, text, pgcode):
    return kind('INSERT INTO tag (name) VALUES (%(name)s)', {'name': 'x'},
                DriverError(text, pgcode))


class RefusedValuesTest(BaseApiTestCase):
    async def create(self, error):
        with patch.object(TagResource, 'create', side_effect=error):
            return await self.build_operation(
                action=constants.CREATE, resource='tags',
                payload=dict(tag=dict(name='x')),
            ).execute()

    async def test_a_refused_value_is_a_400_with_the_first_line(self):
        cases = [
            statement(DataError, 'invalid input syntax for type integer: "x"\nLINE 1: ...',
                      '22P02'),
            statement(DataError, 'integer out of range', '22003'),
            statement(DataError, 'value too long for type character varying(255)', '22001'),
            statement(IntegrityError, 'insert or update on table "permission" violates '
                      'foreign key constraint\nDETAIL:  Key (role_id)=(9) is not present.',
                      '23503'),
            statement(IntegrityError, 'null value in column "id" violates not-null '
                      'constraint\nDETAIL:  Failing row contains (secret, values).', '23502'),
            statement(ProgrammingError, 'column "count" is of type integer but expression '
                      'is of type json', '42804'),
            statement(ProgrammingError, 'operator does not exist: integer = json', '42883'),
            ValueError('A string literal cannot contain NUL (0x00) characters.'),
        ]
        for error in cases:
            with self.subTest(error=str(error)[:60]):
                response = await self.create(error)
                self.assertEqual(response['error']['code'], 400, response)
                message = response['error']['message']
                self.assertTrue(message.startswith('The database refused a value: '), message)
                self.assertNotIn('DETAIL', message)
                self.assertNotIn('LINE 1', message)
                self.assertNotIn('INSERT INTO', message)

    async def test_other_database_errors_are_raised(self):
        # The operation raises them, and the server answers 500 with the trace in its log.
        for error in (statement(ProgrammingError, 'relation "tag" does not exist', '42P01'),
                      ValueError('another value error')):
            with self.subTest(error=str(error)[:60]):
                with self.assertRaises(type(error)):
                    await self.create(error)

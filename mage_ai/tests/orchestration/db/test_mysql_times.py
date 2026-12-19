"""
L-238: SQLAlchemy's DateTime is DATETIME on MySQL and MariaDB, which keeps whole seconds:
MageML's times there lost their microseconds. Its models declare DATETIME(6) there (Time),
and only its models: a DateTime elsewhere in the process, as in a pipeline's pandas
to_sql, keeps the dialect's own type.
"""
import importlib
import pkgutil
from unittest import TestCase

from sqlalchemy import Column, DateTime, Integer, MetaData, Table
from sqlalchemy.dialects import mysql, postgresql, sqlite
from sqlalchemy.dialects.mysql import mariadbconnector
from sqlalchemy.schema import CreateTable

import mage_ai.orchestration.db.models as models
from mage_ai.orchestration.db.models.base import Base, Time


def model_tables():
    for module in pkgutil.iter_modules(models.__path__):
        importlib.import_module(f'{models.__name__}.{module.name}')
    return Base.metadata.tables.values()


def time_types(dialect):
    """Each model time column's type in the dialect's CREATE TABLE."""
    found = {}
    for table in model_tables():
        ddl = str(CreateTable(table).compile(dialect=dialect))
        for column in table.columns:
            if isinstance(column.type, Time):
                line = next(line for line in ddl.splitlines()
                            if line.strip().startswith(f'{column.name} '))
                found[(table.name, column.name)] = line.split()[1].rstrip(',')
    return found


class MySQLTimesTest(TestCase):
    def test_every_model_time_has_microseconds_on_mysql_and_mariadb(self):
        for dialect in (mysql.dialect(), mariadbconnector.dialect()):
            found = time_types(dialect)
            self.assertEqual(len(found), 58)
            self.assertEqual(set(found.values()), {'DATETIME(6)'}, dialect.name)

    def test_other_databases_keep_their_time_types(self):
        self.assertEqual(set(time_types(postgresql.dialect()).values()), {'TIMESTAMP'})
        self.assertEqual(set(time_types(sqlite.dialect()).values()), {'DATETIME'})

    def test_a_datetime_outside_the_models_keeps_the_dialect_type(self):
        table = Table('frame', MetaData(), Column('id', Integer, primary_key=True),
                      Column('at', DateTime()))
        self.assertIn('at DATETIME,', str(CreateTable(table).compile(dialect=mysql.dialect())))

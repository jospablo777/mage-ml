from datetime import datetime, timezone
from typing import Dict

from sqlalchemy import Column, DateTime, Integer, TypeDecorator
from sqlalchemy.dialects import mysql
from sqlalchemy.orm import declarative_base, declared_attr
from sqlalchemy.orm.attributes import flag_modified
from sqlalchemy.orm.collections import InstrumentedList
from sqlalchemy.sql import func

from mage_ai.orchestration.db import db_connection, safe_db_query
from mage_ai.shared.dates import utc_now
from mage_ai.shared.strings import camel_to_snake_case

Base = declarative_base()

class Time(TypeDecorator):
    """
    MageML's times. DATETIME keeps whole seconds on MySQL and MariaDB: a run's started_at
    of 13:21:16.219427 was stored as 13:21:16 (L-238); the migration 41bd447afeb3 changes
    the columns of a database there to DATETIME(6). A time with a UTC offset is stored as
    its UTC time: SQLite and MySQL drop the offset without converting, so a trigger's
    start_time of 08:00-06:00 was read as 08:00 UTC, six hours early (L-253).
    """

    impl = DateTime(timezone=True)
    cache_ok = True

    def load_dialect_impl(self, dialect):
        if dialect.name in ('mysql', 'mariadb'):
            return dialect.type_descriptor(mysql.DATETIME(fsp=6, timezone=True))
        return dialect.type_descriptor(DateTime(timezone=True))

    def process_bind_param(self, value, dialect):
        if isinstance(value, datetime) and value.tzinfo is not None:
            return value.astimezone(timezone.utc)
        return value


class classproperty(property):
    def __get__(self, owner_self, owner_cls):
        return self.fget(owner_cls)


class BaseModel(Base):
    __abstract__ = True

    @declared_attr
    def __tablename__(cls):
        return camel_to_snake_case(cls.__name__)

    @classproperty
    def query(cls):
        return db_connection.session.query(cls)

    @classproperty
    def select(cls):
        return db_connection.session.query

    @property
    def session(self):
        return db_connection.session

    id = Column(
        Integer,
        primary_key=True,
        autoincrement=True,
    )
    # From MageML's clock in UTC, as its other times. The database's now() is the server's
    # local time on MySQL, MariaDB and SQL Server, and whole seconds on MariaDB (L-272); it
    # stays the default of rows written without the models.
    created_at = Column(Time, default=utc_now, server_default=func.now())
    updated_at = Column(
        Time,
        default=utc_now,
        server_default=func.now(),
        onupdate=utc_now,
    )

    @classmethod
    def create(self, **kwargs):
        commit = kwargs.get('commit', True)
        kwargs.pop('commit', None)
        model = self(**kwargs)
        model.save(commit=commit)
        return model

    def full_clean(self, **kwargs) -> None:
        pass

    @classmethod
    @safe_db_query
    def get_by_id(cls, pk):
        # SQLAlchemy warns that a NULL key may raise in a future release; there is no row.
        if pk is None:
            return None
        return db_connection.session.get(cls, pk)

    @classmethod
    def get(self, uuid):
        return self.get_by_id(uuid)

    def save(self, commit=True) -> None:
        # Validate decorator isn’t invoked if value for column is empty. Values are read by
        # attribute: by column name, User's `owner` column read the `owner` property, which
        # queried roles and permissions, flushing the user before it was in the session (a
        # warning at every first start, three queries at every save).
        for attribute in self.__mapper__.column_attrs:
            column = attribute.columns[0].name
            value = getattr(self, attribute.key)
            if value is None and hasattr(self, f'validate_{column}'):
                getattr(self, f'validate_{column}')(column, value)

        self.session.add(self)
        if commit:
            try:
                self.session.commit()
            except Exception as e:
                self.session.rollback()
                raise e

    def update(self, **kwargs) -> None:
        commit = kwargs.pop('commit', True)
        for key, value in kwargs.items():
            if hasattr(self, key):
                unchanged_object = getattr(self, key) is value
                setattr(self, key, value)
                # A dict or list changed in place and set again is the object SQLAlchemy
                # already holds, so it saw no change and did not save it: the error of a
                # failed block run and the metrics of a completed one were lost.
                if unchanged_object and isinstance(value, (dict, list)):
                    flag_modified(self, key)
        if commit:
            try:
                self.session.commit()
            except Exception as e:
                self.session.rollback()
                raise e

    def delete(self, commit: bool = True) -> None:
        self.session.delete(self)
        if commit:
            try:
                self.session.commit()
            except Exception as e:
                self.session.rollback()
                raise e

    def refresh(self):
        self.session.refresh(self)

    def to_dict(self, include_attributes=None) -> Dict:
        def __format_value(value):
            if type(value) is datetime:
                return str(value)
            elif type(value) is InstrumentedList:
                try:
                    value = sorted(value, key=lambda x: x.id)
                except Exception:
                    pass
                return [__format_value(v) for v in value]
            elif hasattr(value, 'to_dict'):
                return value.to_dict()
            return value
        obj_dict = {
            c.name: __format_value(getattr(self, c.name))
            for c in self.__table__.columns
        }
        if include_attributes is not None and len(include_attributes) > 0:
            for attr in include_attributes:
                if hasattr(self, attr):
                    obj_dict[attr] = __format_value(getattr(self, attr))
        return obj_dict

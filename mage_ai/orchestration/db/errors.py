from typing import Dict

from mage_ai.errors.base import MageBaseException


class DoesNotExistError(MageBaseException):
    pass


class InvalidValueError(ValueError):
    """A value a model refuses (a cron expression that does not parse): the API answers 400
    with its message. A ValueError, so callers that catch those keep working."""


class ValidationError(MageBaseException):
    def __init__(self, error: str, metadata: Dict):
        self.error = error
        self.metadata = metadata

    def to_dict(self):
        return dict(
            error=self.error,
            metadata=self.metadata,
        )

from mage_ai.errors.base import MageBaseException


class FileExistsError(MageBaseException):
    pass


class FileNotInProjectError(MageBaseException):
    pass


class FileWriteError(MageBaseException):
    pass


class SerializationError(MageBaseException):
    pass


class PipelineZipTooLargeError(MageBaseException):
    pass


class InvalidPipelineZipError(MageBaseException):
    pass


class PipelineNotFoundError(MageBaseException):
    """A pipeline that is not in the project: the API answers 404 for it (it answered 500)."""

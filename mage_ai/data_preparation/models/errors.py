from mage_ai.errors.base import MageBaseException


class AlreadyExistsError(MageBaseException):
    """A pipeline, block or file of that name is already there: the API answers 409."""


class FileExistsError(AlreadyExistsError):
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


class BlockContentConflictError(MageBaseException):
    """
    A save of block code written over a change made since the code was opened (another
    browser, another user): the API answers 409 and writes nothing.
    """

    def __init__(self, block_uuids):
        self.block_uuids = list(block_uuids)
        names = ', '.join(self.block_uuids)
        them = 'it' if len(self.block_uuids) == 1 else 'them'
        super().__init__(
            f'{names} changed since this editor opened {them} (another browser or another '
            'user saved it). Nothing was saved, so that change is kept: copy your edit, '
            'reload the page to see the other one, then apply yours.'
        )


class BlockTestsFailed(Exception):
    """A block's tests failed. Each failure was printed with its own traceback (the test's
    file and line); the place this is raised from tells nothing more."""

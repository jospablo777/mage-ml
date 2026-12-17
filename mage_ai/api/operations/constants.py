from mage_ai.shared.enum import StrEnum

ALL = 'all'
CREATE = 'create'
DELETE = 'delete'
DETAIL = 'detail'
LIST = 'list'
UPDATE = 'update'

READ = 'read'
WRITE = 'write'

FILE_KEY_NAME = 'file'

META_KEY_FORMAT = '_format'
META_KEY_LIMIT = '_limit'
META_KEY_OFFSET = '_offset'
# The most records a list answers in one page: a larger _limit gets this many, with
# metadata.next true, and the rest with _offset.
MAX_PAGE_SIZE = 10_000
META_KEY_ORDER_BY = '_order_by[]'

COOKIE_PREFIX = '__COOKIE__'


class OperationType(StrEnum):
    ALL = ALL
    CREATE = CREATE
    DELETE = DELETE
    DETAIL = DETAIL
    LIST = LIST
    UPDATE = UPDATE

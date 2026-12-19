"""
True/false settings read from YAML and JSON files (L-244, L-245). bool() of a text is True
unless it is empty, so a quoted "false" meant true: a trigger skipped runs, a release
policy promoted a worse model, a column lost its NOT NULL. flag() reads clear boolean text
as its boolean and refuses anything else, naming the setting.
"""
from typing import Any

TRUE_TEXTS = frozenset({'true', 'yes', 'on', '1'})
FALSE_TEXTS = frozenset({'false', 'no', 'off', '0'})


class FlagError(ValueError):
    """A true/false setting holds something that is neither."""


def flag(value: Any, default: bool, what: str) -> bool:
    """
    value as a boolean: true or false as given; absent (None) the default; the texts true,
    false, yes, no, on, off, 1 and 0 in any case and with spaces around, and the integers 1
    and 0, as their boolean. Anything else raises FlagError naming `what` and the value.
    """
    if value is None:
        return default
    if isinstance(value, bool):
        return value
    if isinstance(value, int) and value in (0, 1):
        return value == 1
    if isinstance(value, str):
        text = value.strip().lower()
        if text in TRUE_TEXTS:
            return True
        if text in FALSE_TEXTS:
            return False
    raise FlagError(f'{what} must be true or false, not {value!r}.')

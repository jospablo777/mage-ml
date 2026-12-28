import re
import time
from typing import Callable, Dict, List, Optional, Sequence

from mage_ai.shared import stopping


def retryable(error: BaseException) -> bool:
    """
    Whether another attempt could end differently. Not for code that does not parse or
    compile, nor for an error that says so itself (`retryable = False`, as StopRetrying in
    mage_ai/retries.py).
    """
    return getattr(error, 'retryable', True) is not False and not isinstance(error, SyntaxError)


def error_types(error: BaseException) -> List[str]:
    """The names never_retry can use for an error: its class and those it derives from, each
    alone and with its module. An error from another process brings its own (error_types)."""
    names = list(getattr(error, 'error_types', None) or [])
    for kind in type(error).__mro__:
        if kind not in (object, BaseException, Exception):
            names += [kind.__name__, f'{kind.__module__}.{kind.__qualname__}']
    return names


def never_retry_match(error: BaseException, never_retry: Sequence[str]) -> Optional[str]:
    """
    The entry of never_retry that an error matches: the name of its type, or a text in its
    message as whole words, so "404" is in "HTTPError: 404 Client Error" and not in "row
    1404". Never in a traceback, which has line numbers and code. The service engine
    matches the same way (Retry::never_retries in core/src/manifest.rs).
    """
    if not never_retry:
        return None
    names = error_types(error)
    # An error from another process has the traceback in its text, and the message apart.
    message = getattr(error, 'error_message', None)
    message = str(error) if message is None else message
    for entry in never_retry:
        if entry in names or re.search(
            rf'(?<!\w){re.escape(entry)}(?!\w)', message, re.IGNORECASE,
        ):
            return entry
    return None


def not_retried_text(matched: str) -> str:
    return f'Not tried again: never_retry in its retry_config has "{matched}".'


def retry_wait(retry: int, delay: float, max_delay: float, exponential_backoff: bool) -> float:
    """
    The seconds before a retry, the first being 1: the delay, doubled for each retry before
    it with exponential backoff, up to max_delay. A delay above max_delay is kept as it is.
    """
    if not exponential_backoff:
        return delay
    # Bounded before the power: 2 ** 5000 does not fit in a float.
    return min(delay * 2 ** min(retry - 1, 64), max(max_delay, delay))


def retry(
    retries: int = 2,
    delay: int = 5,
    max_delay: int = 60,
    exponential_backoff: bool = True,
    logger=None,
    logging_tags: Dict = None,
    retry_metadata: Dict = None,
    never_retry: Sequence[str] = (),
    on_retry: Optional[Callable[[float, float], None]] = None,
):
    """
    Create the decorator to retry a method

    Args:
        retries (int, optional): Number of retry attempts.
        delay (int, optional): Delay between retries. If using exponential backoff retry,
            delay will be multiplied by 2 for each additional retry.
        max_delay (int, optional): The longest wait between two attempts, in `mage run`, in
            triggered runs and in services. It was the limit of all the waits together in
            triggered runs, so `retries: 3, delay: 30` made one retry there.
        exponential_backoff (bool, optional): Whether to use exponential backoff retry.
        never_retry: Error types and texts that end the attempts (never_retry_match).
        on_retry: Called before each wait with the seconds the failed attempt took and those
            of the wait.
    """
    if logging_tags is None:
        logging_tags = dict()

    def retry_decorator(func):
        def retry_func(*args, **kwargs):
            max_attempts = max(retries, 0) + 1
            for attempt in range(1, max_attempts + 1):
                started = time.monotonic()
                try:
                    if retry_metadata:
                        retry_metadata['attempts'] = (retry_metadata.get('attempts', 0) or 0) + 1

                    return func(*args, **kwargs)
                except Exception as e:
                    if not retryable(e):
                        raise
                    matched = never_retry_match(e, never_retry)
                    if matched is not None:
                        if attempt < max_attempts:
                            text = not_retried_text(matched)
                            if logger is None:
                                print(text)
                            else:
                                logger.warning(text, **logging_tags)
                        raise
                    message = (
                        f'Exception thrown when attempting to run {func}, attempt '
                        f'{attempt} of {max_attempts}'
                    )
                    if logger is None:
                        print(message)
                    else:
                        logger.warning(message, error=e, **logging_tags)
                    if attempt == max_attempts:
                        raise
                    wait = retry_wait(attempt, delay, max_delay, exponential_backoff)
                    if on_retry is not None:
                        on_retry(time.monotonic() - started, wait)
                    if not stopping.pause(wait):
                        raise
        return retry_func
    return retry_decorator

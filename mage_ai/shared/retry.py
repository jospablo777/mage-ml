from typing import Dict

from mage_ai.shared import stopping


def retryable(error: BaseException) -> bool:
    """
    Whether another attempt could end differently. Not for code that does not parse or
    compile, nor for an error that says so itself (`retryable = False`).
    """
    return getattr(error, 'retryable', True) is not False and not isinstance(error, SyntaxError)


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
    """
    if logging_tags is None:
        logging_tags = dict()

    def retry_decorator(func):
        def retry_func(*args, **kwargs):
            max_attempts = max(retries, 0) + 1
            for attempt in range(1, max_attempts + 1):
                try:
                    if retry_metadata:
                        retry_metadata['attempts'] = (retry_metadata.get('attempts', 0) or 0) + 1

                    return func(*args, **kwargs)
                except Exception as e:
                    if not retryable(e):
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
                    if not stopping.pause(
                        retry_wait(attempt, delay, max_delay, exponential_backoff),
                    ):
                        raise
        return retry_func
    return retry_decorator

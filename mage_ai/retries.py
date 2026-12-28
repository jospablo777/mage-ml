"""
What a block's code says about its retries:

    from mage_ai.retries import StopRetrying

    if response.status_code == 404:
        raise StopRetrying('The file of 2031 is not published yet')

Workers and exported services import this module too: standard library only.
"""


class StopRetrying(Exception):
    """The block fails now, whatever its retry_config says: another attempt would end the
    same way."""

    # What mage_ai.shared.retry and the Python worker read, on any exception.
    retryable = False

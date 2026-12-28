import logging
import sys
import traceback
import uuid
from typing import Dict

import simplejson

from mage_ai.shared.dates import as_utc, utc_now
from mage_ai.shared.hash import merge_dict
from mage_ai.shared.parsers import encode_complex


def _formatted(message, args):
    """
    The message with logging's %-style arguments applied: logger.info('%d rows', n) raised
    a TypeError in blocks, which get a DictLogger in runs.
    """
    if args and isinstance(message, str):
        return message % args
    return message


class DictLogger():
    def __init__(self, logger: logging.Logger, logging_tags: Dict = None):
        self.logger = logger
        if logging_tags is None:
            logging_tags = dict()
        self.logging_tags = logging_tags

    def critical(self, message, *args, **kwargs):
        self.__send_message('critical', _formatted(message, args), **kwargs)

    def debug(self, message, *args, **kwargs):
        self.__send_message('debug', _formatted(message, args), **kwargs)

    def error(self, message, *args, **kwargs):
        self.__send_message('error', _formatted(message, args), **kwargs)

    def exception(self, message, *args, **kwargs):
        self.__send_message('exception', _formatted(message, args), **kwargs)

    def info(self, message, *args, **kwargs):
        self.__send_message('info', _formatted(message, args), **kwargs)

    def log(self, log_level, message, *args, **kwargs):
        self.__send_message('log', _formatted(message, args), log_level=log_level, **kwargs)

    def warning(self, message, *args, **kwargs):
        self.__send_message('warning', _formatted(message, args), **kwargs)

    def warn(self, message, *args, **kwargs):
        """
        Same as warning, but in some cases we may need to use warn instead of warning
        """
        self.__send_message('warning', _formatted(message, args), **kwargs)

    def __send_message(
        self,
        method_name,
        message,
        error=None,
        log_level=None,
        **kwargs,
    ):
        now = utc_now()
        data = dict(
            level=logging.getLevelName(log_level) if log_level else method_name.upper(),
            message=message,
            timestamp=as_utc(now).timestamp(),
            uuid=uuid.uuid4().hex,
        )

        if error:
            data['error'] = traceback.format_exc()
            data['error_stack'] = traceback.format_stack()
            data['error_stacktrace'] = str(error)

        msg = simplejson.dumps(
            merge_dict(self.logging_tags or dict(), merge_dict(kwargs, data)),
            default=encode_complex,
            ignore_nan=True,
        )

        if log_level is None:
            getattr(self.logger, method_name)(msg)
        else:
            getattr(self.logger, method_name)(log_level, msg)

    def __getattr__(self, method_name):
        if method_name not in [
            '__send_message',
            'critical',
            'debug',
            'error',
            'exception',
            'info',
            'log',
            'warning',
            'warn',
        ]:
            return getattr(self.logger, method_name)
        return getattr(self, method_name)


class BlockPrintLogger():
    """
    The logger a block gets in runs that give it none (mage run): kwargs.get('logger') was
    None there, so a block written for triggered runs failed on logger.info(...). Takes the
    calls DictLogger takes and prints "LEVEL block: message" to the block's output.
    """

    def __init__(self, block_uuid: str, level: int = logging.INFO):
        self.block_uuid = block_uuid
        self.level = level

    def _print(self, level: int, message, args, error=None, **kwargs) -> None:
        if level < self.level:
            return
        print(f'{logging.getLevelName(level)} {self.block_uuid}: {_formatted(message, args)}')
        if error is not None:
            print(''.join(traceback.format_exception(error)), end='')

    def critical(self, message, *args, **kwargs):
        self._print(logging.CRITICAL, message, args, **kwargs)

    def debug(self, message, *args, **kwargs):
        self._print(logging.DEBUG, message, args, **kwargs)

    def error(self, message, *args, **kwargs):
        self._print(logging.ERROR, message, args, **kwargs)

    def exception(self, message, *args, **kwargs):
        self._print(logging.ERROR, message, args, **kwargs)

    def info(self, message, *args, **kwargs):
        self._print(logging.INFO, message, args, **kwargs)

    def log(self, log_level, message, *args, **kwargs):
        self._print(log_level, message, args, **kwargs)

    def warning(self, message, *args, **kwargs):
        self._print(logging.WARNING, message, args, **kwargs)

    warn = warning


class TerminalLogger(BlockPrintLogger):
    """
    The logger of the block executor when a person runs one block (mage run --block-uuid)
    that no stage can hold: the block's own output as it printed it, and the executor's
    messages with their level. Its records were JSON, with the output inside them (F-46).
    """

    def __init__(self, block_uuid: str, level: int = logging.INFO):
        super().__init__(block_uuid, level)
        # The terminal, not sys.stdout: while the block runs, that is a stream that logs here.
        self.terminal = sys.stdout
        self.logging_tags = {}

    def _print(self, level: int, message, args, error=None, **_tags) -> None:
        if level < self.level:
            return
        text = str(_formatted(message, args))
        if level > logging.INFO:
            text = f'[{logging.getLevelName(level)}] {text}'
        if error is not None and str(error) not in text:
            # Its traceback is printed once, when the run fails.
            text += f' ({type(error).__name__}: {error})'
        print(text, file=self.terminal, flush=True)

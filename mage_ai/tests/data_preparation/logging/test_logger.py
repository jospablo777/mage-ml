"""Log entries carry the real time as a UTC epoch, whatever the machine's time zone."""
import contextlib
import io
import json
import logging
import os
import time
import unittest

from mage_ai.data_preparation.logging.logger import BlockPrintLogger, DictLogger


class CapturingHandler(logging.Handler):
    def __init__(self):
        super().__init__()
        self.messages = []

    def emit(self, record):
        self.messages.append(record.getMessage())


class LogTimestampTest(unittest.TestCase):
    def setUp(self):
        # A machine west of UTC, where a naive UTC time read as local was hours off.
        previous = os.environ.get('TZ')
        os.environ['TZ'] = 'America/Costa_Rica'
        time.tzset()

        def restore():
            if previous is None:
                os.environ.pop('TZ', None)
            else:
                os.environ['TZ'] = previous
            time.tzset()

        self.addCleanup(restore)

    def test_the_timestamp_is_now_in_utc(self):
        logger = logging.getLogger('mage_test_log_timestamp')
        handler = CapturingHandler()
        logger.addHandler(handler)
        logger.setLevel(logging.INFO)
        self.addCleanup(logger.removeHandler, handler)

        DictLogger(logger).info('started')

        entry = json.loads(handler.messages[-1])
        self.assertAlmostEqual(entry['timestamp'], time.time(), delta=5)


class LoggingArgumentsTest(unittest.TestCase):
    def test_dict_logger_applies_percent_arguments(self):
        # Blocks get a DictLogger in runs; logger.info('%d rows', n) raised a TypeError.
        logger = logging.getLogger('mage_test_log_arguments')
        handler = CapturingHandler()
        logger.addHandler(handler)
        logger.setLevel(logging.INFO)
        self.addCleanup(logger.removeHandler, handler)

        DictLogger(logger).info('%d rows from %s', 3, 'orders')
        DictLogger(logger).warning('100% done')

        messages = [json.loads(m)['message'] for m in handler.messages]
        self.assertEqual(messages, ['3 rows from orders', '100% done'])

    def test_block_print_logger_prints_level_block_and_message(self):
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            logger = BlockPrintLogger('clean_orders')
            logger.info('%d rows', 3)
            logger.warning('late rows: 2')
            logger.debug('below the level')
        self.assertEqual(out.getvalue(), 'INFO clean_orders: 3 rows\n'
                                         'WARNING clean_orders: late rows: 2\n')

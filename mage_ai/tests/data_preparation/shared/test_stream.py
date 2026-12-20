import errno
import io
import logging
import sys
from contextlib import redirect_stderr, redirect_stdout
from unittest import TestCase
from unittest.mock import patch

from mage_ai.data_preparation.shared.stream import MAX_LINE, StreamToLogger


class Recorder:
    def __init__(self):
        self.messages = []

    def log(self, level, message, **tags):
        self.messages.append((level, message, tags))


class StreamToLoggerTest(TestCase):
    def stream(self):
        recorder = Recorder()
        return recorder, StreamToLogger(recorder, logging_tags=dict(block_uuid='load'))

    def test_a_print_with_several_values_is_one_message(self):
        recorder, stream = self.stream()
        with redirect_stdout(stream):
            print('loading for', '2026-10-21', 3)
        self.assertEqual(recorder.messages,
                         [(logging.INFO, 'loading for 2026-10-21 3', dict(block_uuid='load'))])

    def test_blank_lines_and_spaces_are_kept(self):
        recorder, stream = self.stream()
        with redirect_stdout(stream):
            print('  indented  ')
            print()
            print('a\nb')
        self.assertEqual([m[1] for m in recorder.messages], ['  indented  ', '', 'a', 'b'])

    def test_a_line_without_its_end_is_logged_on_flush(self):
        recorder, stream = self.stream()
        with redirect_stdout(stream):
            print('progress', end='')
        self.assertEqual(recorder.messages, [])
        stream.flush()
        self.assertEqual([m[1] for m in recorder.messages], ['progress'])
        stream.flush()
        self.assertEqual(len(recorder.messages), 1)

    def test_carriage_returns_end_lines_and_long_lines_come_in_parts(self):
        recorder, stream = self.stream()
        stream.write('10%\r20%\r\n')
        stream.write('x' * (MAX_LINE + 5))
        self.assertEqual([m[1] for m in recorder.messages[:2]], ['10%', '20%'])
        self.assertEqual(len(recorder.messages[2][1]), MAX_LINE)
        stream.flush()
        self.assertEqual(recorder.messages[3][1], 'xxxxx')

    def test_a_block_run_logs_its_last_line_without_a_newline(self):
        from mage_ai.data_preparation.models.block import Block

        recorder = Recorder()
        block = Block('printer', 'printer', 'data_loader')
        with block._redirect_streams(logger=recorder, logging_tags=dict(block_uuid='printer')):
            print('first', 'line')
            print('no newline', end='')
        self.assertEqual([m[1] for m in recorder.messages], ['first line', 'no newline'])


class FullDisk:
    def write(self, text):
        raise OSError(errno.ENOSPC, 'No space left on device')

    def flush(self):
        pass


class FullDiskTest(TestCase):
    def test_a_log_handler_on_a_full_disk_reports_and_does_not_loop(self):
        """
        L-280: with the data folder full, a block run's log handler failed to write; logging
        reported that on sys.stderr, which a block run redirects to its logger, whose handler
        failed again: the loop ended in RecursionError, and the block run failed with
        "maximum recursion depth exceeded" in place of the full disk.
        """
        logger = logging.getLogger('mage_ai.tests.stream.full_disk')
        logger.propagate = False
        # Block run loggers log at INFO, and the stream logs what it is given at INFO.
        logger.setLevel(logging.INFO)
        self.addCleanup(logger.setLevel, logging.NOTSET)
        handler = logging.StreamHandler(FullDisk())
        logger.addHandler(handler)
        self.addCleanup(logger.removeHandler, handler)

        class Forward:
            def log(self, level, message, **tags):
                logger.log(level, message)

        stream = StreamToLogger(Forward())
        real_stderr = io.StringIO()
        with patch.object(sys, '__stderr__', real_stderr), redirect_stderr(stream):
            logger.warning('a line the block logs')

        self.assertIn('No space left on device', real_stderr.getvalue())

    def test_a_run_log_file_on_a_full_disk_is_reported_once_and_written_again_later(self):
        import tempfile

        from mage_ai.data_preparation.logging.logger_manager import RunLogFileHandler

        folder = tempfile.mkdtemp()
        path = f'{folder}/run.log'
        handler = RunLogFileHandler(path, encoding='utf-8')
        self.addCleanup(handler.close)
        logger = logging.getLogger('mage_ai.tests.stream.run_log')
        logger.propagate = False
        logger.setLevel(logging.INFO)
        logger.addHandler(handler)
        self.addCleanup(logger.removeHandler, handler)
        self.addCleanup(logger.setLevel, logging.NOTSET)

        class Forward:
            def log(self, level, message, **tags):
                logger.log(level, message)

        working = handler.stream
        handler.stream = FullDisk()
        real_stderr = io.StringIO()
        with patch.object(sys, '__stderr__', real_stderr), \
                redirect_stderr(StreamToLogger(Forward())):
            for number in range(100):
                logger.info('line %s', number)
            report = real_stderr.getvalue()
            # The space is back.
            handler.stream = working
            logger.info('after the disk was freed')

        self.assertEqual(report.count('MageML could not write the log file'), 1, report)
        self.assertIn(path, report)
        self.assertIn('No space left on device', report)
        handler.flush()
        with open(path, encoding='utf-8') as file:
            self.assertIn('after the disk was freed', file.read())

    def test_closing_a_run_log_on_a_full_disk_reports_once_and_raises_nothing(self):
        """
        L-282: closing a block run's log handler flushed it; on a full disk the flush and then
        the close raised, and the logger's finalizer printed both: 60 tracebacks in 3
        minutes, one pair for each log closed while the disk stayed full.
        """
        import tempfile

        from mage_ai.data_preparation.logging.logger_manager import RunLogFileHandler

        class FullDiskFile:
            closed = False

            def write(self, text):
                raise OSError(errno.ENOSPC, 'No space left on device')

            def flush(self):
                raise OSError(errno.ENOSPC, 'No space left on device')

            def close(self):
                self.closed = True
                raise OSError(errno.ENOSPC, 'No space left on device')

        real_stderr = io.StringIO()
        with patch.object(sys, '__stderr__', real_stderr):
            for _ in range(5):
                handler = RunLogFileHandler(f'{tempfile.mkdtemp()}/run.log', encoding='utf-8')
                handler.stream.close()
                full = FullDiskFile()
                handler.stream = full
                handler.close()
                self.assertTrue(full.closed)

        self.assertNotIn('Traceback', real_stderr.getvalue())
        self.assertLessEqual(real_stderr.getvalue().count('MageML could not'), 5)

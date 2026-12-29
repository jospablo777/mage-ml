import copy
import io
import json
import logging
import os
import pickle
import sys
import tempfile
import textwrap
import unittest
from datetime import datetime
from unittest.mock import patch

import numpy as np
import pandas as pd
import polars as pl

from mage_ai.pipeline_services.runtime import worker
from mage_ai.tests.base_test import TestCase


class WorkerTestCase(TestCase):
    def setUp(self):
        super().setUp()
        self.directory = tempfile.mkdtemp()

    def block(self, code: str, block_type: str = 'transformer', name: str = 'block') -> dict:
        path = os.path.join(self.directory, f'{name}.py')
        with open(path, 'w') as file:
            file.write(textwrap.dedent(code))
        return dict(uuid=name, type=block_type, file=path, configuration={'a': 1})

    def run_block(self, code: str, inputs=(), kwargs=None, block_type='transformer', **extra):
        request = dict(
            block=self.block(code, block_type),
            inputs=list(inputs),
            kwargs=kwargs or {},
            output_dir=os.path.join(self.directory, 'out'),
            **extra,
        )
        return worker.run_block(request)

    def write(self, value, name='in') -> dict:
        directory = os.path.join(self.directory, name)
        os.makedirs(directory, exist_ok=True)
        return worker.write_output(value, directory, 0)


class OutputsTest(WorkerTestCase):
    def test_a_returned_list_or_tuple_is_several_outputs_and_none_is_none(self):
        result = self.run_block('''
            @transformer
            def f():
                return [1, {'a': 2}]
        ''')
        self.assertEqual([o['kind'] for o in result['outputs']], ['json', 'json'])
        self.assertEqual(len(self.run_block('''
            @transformer
            def f():
                return (1, 2, 3)
        ''')['outputs']), 3)
        self.assertEqual(self.run_block('''
            @transformer
            def f():
                return None
        ''')['outputs'], [])

    def test_tables_keep_their_types_through_files(self):
        frame = pd.DataFrame({
            'n': pd.Series([1, None], dtype='Int64'),
            'when': pd.to_datetime(['2026-01-01', '2026-01-02']).tz_localize('UTC'),
            'kind': pd.Categorical(['a', 'b']),
            'text': pd.Series(['x', None], dtype='str'),
        }, index=pd.Index(['r1', 'r2'], name='row'))
        record = self.write(frame)
        self.assertEqual(record['origin'], 'pandas')
        back = worker.read_input(record)
        pd.testing.assert_frame_equal(back, frame)

        polars_frame = pl.DataFrame({'a': [1, None], 'b': ['x', 'y']})
        record = self.write(polars_frame, 'pl')
        self.assertEqual(record['rows'], 2)
        self.assertTrue(worker.read_input(record).equals(polars_frame))

        lazy = self.write(polars_frame.lazy().filter(pl.col('b') == 'y'), 'lazy')
        self.assertEqual(lazy['rows'], 1)
        self.assertEqual(worker.read_input(lazy).to_dicts(), [{'a': None, 'b': 'y'}])

        series = pd.Series([1.5, 2.5], name='x')
        pd.testing.assert_series_equal(worker.read_input(self.write(series, 's')), series)

    def test_arrow_backed_pandas_columns_come_back(self):
        import pyarrow as pa

        frame = pd.DataFrame({
            'id': [1, 2],
            'tags': pd.Series([[1, 2], [3]], dtype=pd.ArrowDtype(pa.list_(pa.int64()))),
            'score': pd.Series([1.5, None], dtype=pd.ArrowDtype(pa.float64())),
        })
        back = worker.read_input(self.write(frame))
        pd.testing.assert_frame_equal(back, frame)

    def test_columns_of_lists_cross_as_arrow_and_come_back_as_lists(self):
        # Tags and embeddings: as a pickle, a worker with another pandas could not read them.
        frame = pd.DataFrame({
            'id': [1, 2, 3],
            'tags': [['a', 'b'], None, []],
            'embedding': [[0.5, 1.5], [2.5, 3.5], [4.5, 5.5]],
            'nested': [[[1], [2, 3]], [[4]], None],
        })
        record = self.write(frame)
        self.assertEqual((record['kind'], record['format']), ('frame', 'ipc'))
        back = worker.read_input(record)
        pd.testing.assert_frame_equal(back, frame)
        self.assertIs(type(back['embedding'][0]), list)
        self.assertIs(type(back['embedding'][0][0]), float)
        self.assertIs(type(back['nested'][0][1]), list)

    def test_object_ints_and_times_of_several_zones_cross_as_they_are(self):
        # pandas read ints beside a missing value back from Arrow as floats
        # (9007199254740993 became 9007199254740992.0), and Arrow keeps one zone per column.
        import datetime

        central = datetime.timezone(datetime.timedelta(hours=-6))
        frame = pd.DataFrame({
            'order_id': pd.Series([9007199254740993, None, 1234567890123456789], dtype=object),
            'placed_at': pd.Series([
                datetime.datetime(2026, 1, 1, tzinfo=datetime.timezone.utc),
                datetime.datetime(2026, 1, 1, tzinfo=central),
                None,
            ], dtype=object),
        })
        frame.index = pd.Index(['a', 'b', 'c'], name='key')
        record = self.write(frame, 'objects')
        self.assertEqual((record['kind'], record['format']), ('frame', 'ipc'))
        back = worker.read_input(record)
        pd.testing.assert_frame_equal(back, frame)
        self.assertEqual([v.utcoffset() for v in back['placed_at'][:2]],
                         [datetime.timedelta(0), datetime.timedelta(hours=-6)])

    def test_pandas_timestamps_of_several_zones_cross_as_they_are(self):
        """
        What pandas makes of times in several zones: an object column of Timestamps. The
        zone check took datetime objects only, so Arrow read them back in the first zone
        (review, I-1052); and a Timestamp keeps nanoseconds, which datetime drops.
        """
        frame = pd.DataFrame({'placed_at': pd.Series([
            pd.Timestamp('2026-01-01 00:00:00.000000001', tz='UTC'),
            pd.Timestamp('2026-01-01 08:00', tz='America/Chicago'),
            None,
        ], dtype=object)})
        record = self.write(frame, 'timestamps')
        self.assertEqual((record['kind'], record['format']), ('frame', 'ipc'))
        back = worker.read_input(record)
        pd.testing.assert_frame_equal(back, frame)
        # Each keeps its offset (sent as ISO text, a named zone comes back as its offset at
        # that time, as for datetime objects).
        self.assertEqual([v.utcoffset() for v in back['placed_at'][:2]],
                         [pd.Timedelta(0), pd.Timedelta(hours=-6)])
        self.assertIs(type(back['placed_at'][0]), pd.Timestamp)
        self.assertEqual(back['placed_at'][0].nanosecond, 1)

    def test_dates_beside_datetimes_keep_their_times(self):
        """An object column of dates and datetimes went to Arrow, which made it a date column
        from its first value: 2026-01-01T12:00:00+00:00 came back as 2026-01-01, its time
        and zone dropped without an error (L-227)."""
        import datetime

        moment = datetime.datetime(2026, 1, 1, 12, tzinfo=datetime.timezone.utc)
        frame = pd.DataFrame({'at': pd.Series([datetime.date(2026, 1, 1), moment, None],
                                              dtype=object)})
        back = worker.read_input(self.write(frame, 'dates_and_times'))
        self.assertEqual(back['at'].tolist(), [datetime.date(2026, 1, 1), moment, None])

    def test_named_zones_cross_as_named_zones(self):
        """Times sent as ISO text came back in fixed offsets: America/New_York was UTC-05:00,
        and a day after 2026-03-07 12:00 there was 12:00-05:00, across the change to
        daylight saving time, where the block that made it would have 12:00-04:00 (L-228)."""
        import datetime
        import zoneinfo

        import pytz

        new_york, paris = zoneinfo.ZoneInfo('America/New_York'), zoneinfo.ZoneInfo('Europe/Paris')
        columns = {
            'zoneinfo': [datetime.datetime(2026, 3, 7, 12, tzinfo=new_york),
                         datetime.datetime(2026, 3, 7, 12, tzinfo=paris), None],
            'pytz': [pytz.timezone('America/New_York').localize(datetime.datetime(2026, 3, 7, 12)),
                     pytz.timezone('Europe/Paris').localize(datetime.datetime(2026, 3, 7, 12)),
                     None],
            'timestamps': [pd.Timestamp('2026-03-07 12:00', tz='America/New_York'),
                           pd.Timestamp('2026-03-07 12:00', tz='Europe/Paris'), None],
        }
        for name, values in columns.items():
            with self.subTest(name):
                frame = pd.DataFrame({'at': pd.Series(values, dtype=object)})
                back = worker.read_input(self.write(frame, f'zones_{name}'))['at'].tolist()
                self.assertEqual(back, values)
                for sent, got in zip(values[:2], back[:2]):
                    self.assertIs(type(got), type(sent))
                    self.assertEqual(str(got.tzinfo), str(sent.tzinfo))
                    later = got + datetime.timedelta(days=1)
                    self.assertEqual(later.isoformat(),
                                     (sent + datetime.timedelta(days=1)).isoformat())

    def test_an_object_column_of_times_in_one_zone_stays_datetimes(self):
        """An object column of datetime objects in one zone went to Arrow and came back as
        Timestamps: a day later was 24 hours later, 13:00 across the change to daylight
        saving time instead of 12:00 (L-228). Naive times stay naive."""
        import datetime
        import zoneinfo

        new_york = zoneinfo.ZoneInfo('America/New_York')
        for name, values in (
            ('zoned', [datetime.datetime(2026, 3, 7, 12, tzinfo=new_york),
                       datetime.datetime(2026, 7, 7, 12, tzinfo=new_york), None]),
            ('naive', [datetime.datetime(2026, 3, 7, 12), datetime.datetime(1, 1, 1), None]),
        ):
            with self.subTest(name):
                frame = pd.DataFrame({'at': pd.Series(values, dtype=object)})
                record = self.write(frame, f'one_zone_{name}')
                # Still a timestamp column in the file: other languages' blocks read times.
                import pyarrow as pa
                import pyarrow.ipc as ipc

                with pa.memory_map(record['path']) as source:
                    self.assertTrue(pa.types.is_timestamp(
                        ipc.open_file(source).read_all().schema.field('at').type))
                back = worker.read_input(record)['at']
                self.assertEqual(back.dtype, object)
                self.assertEqual(back.tolist(), values)
                self.assertIs(type(back[0]), datetime.datetime)
                self.assertEqual((back[0] + datetime.timedelta(days=1)).isoformat(),
                                 (values[0] + datetime.timedelta(days=1)).isoformat())

    def test_ints_beside_floats_keep_each_value(self):
        frame = pd.DataFrame({'amount': pd.Series([1, 2.5, None], dtype=object)})
        back = worker.read_input(self.write(frame, 'numbers'))
        self.assertEqual(back['amount'].tolist(), [1, 2.5, None])
        self.assertIs(type(back['amount'][0]), int)

    def test_lists_arrow_would_change_stay_a_pickle_and_arrays_stay_arrays(self):
        for name, column in (
            ('dicts', [[{'a': 1}], [{'b': 2}]]),
            ('mixed', [['a', 1], ['b', 2]]),
            ('lists_and_strings', [['a'], 'b']),
        ):
            record = self.write(pd.DataFrame({'x': column}), name)
            self.assertEqual(record['kind'], 'pickle', name)
            self.assertEqual(worker.read_input(record)['x'].tolist(), column)
        arrays = pd.DataFrame({'x': [np.array([1.5, 2.5]), np.array([3.5])]})
        back = worker.read_input(self.write(arrays, 'arrays'))
        self.assertIsInstance(back['x'][0], np.ndarray)

    def test_tables_arrow_refuses_or_changes_still_cross(self):
        # Arrow refuses duplicate names with a ValueError, which stopped the block.
        duplicated = pd.DataFrame([[1, 2]], columns=['a', 'a'])
        record = self.write(duplicated, 'duplicated')
        self.assertEqual(record['kind'], 'pickle')
        pd.testing.assert_frame_equal(worker.read_input(record), duplicated)
        # Arrow keeps a DatetimeIndex's values, not its frequency.
        daily = pd.DataFrame({'a': [1, 2]},
                             index=pd.date_range('2026-01-01', periods=2, tz='Europe/Madrid'))
        back = worker.read_input(self.write(daily, 'daily'))
        pd.testing.assert_frame_equal(back, daily)
        self.assertEqual(back.index.freqstr, 'D')

    def test_a_value_that_cannot_leave_its_process_says_what_to_return(self):
        import threading

        # Nothing can pickle a lock, cloudpickle included.
        with self.assertRaises(worker.BlockError) as raised:
            self.write(threading.Lock(), 'lock')
        self.assertEqual(raised.exception.phase, 'output')
        self.assertIn('The block returned a _thread.lock, which cannot leave its process',
                      str(raised.exception))
        self.assertIn('Return a table (pandas or Polars)', str(raised.exception))
        # A generator gets its own reason.
        with self.assertRaises(worker.BlockError) as raised:
            self.write((i for i in range(3)), 'generator')
        self.assertEqual(raised.exception.phase, 'output')
        self.assertIn('a generator runs inside the block', str(raised.exception))

    def test_a_table_reaches_a_python_without_its_library_as_what_it_has(self):
        from unittest.mock import patch

        polars_record = self.write(pl.DataFrame({'x': [1, 2]}), 'polars')
        pandas_record = self.write(pd.DataFrame({'x': [1, 2]}), 'pandas')
        series_record = self.write(pd.Series([1, 2], name='x'), 'series')
        with patch.dict('sys.modules', {'polars': None}), \
                patch('sys.stderr', new_callable=io.StringIO) as log:
            back = worker.read_input(polars_record)
        self.assertIsInstance(back, pd.DataFrame)
        self.assertEqual(back['x'].tolist(), [1, 2])
        self.assertIn('arrives as a pandas DataFrame', log.getvalue())

        with patch.dict('sys.modules', {'pandas': None}), \
                patch('sys.stderr', new_callable=io.StringIO) as log:
            back = worker.read_input(pandas_record)
            series = worker.read_input(series_record)
        self.assertIsInstance(back, pl.DataFrame)
        self.assertEqual(back['x'].to_list(), [1, 2])
        self.assertIsInstance(series, pl.Series)
        self.assertIn('arrives as a Polars DataFrame', log.getvalue())

        with patch.dict('sys.modules', {'pyarrow': None, 'polars': None}), \
                self.assertRaises(worker.BlockError) as raised:
            worker.read_input(pandas_record)
        self.assertEqual(raised.exception.phase, 'input')
        self.assertIn('this Python cannot read it: it has pandas. Add pandas and pyarrow, '
                      'or polars, to the dependencies', str(raised.exception))

    def test_other_values_choose_a_format_that_keeps_them(self):
        array = np.arange(6).reshape(2, 3)
        record = self.write(array, 'np')
        self.assertEqual(record['kind'], 'numpy')
        np.testing.assert_array_equal(worker.read_input(record), array)
        # NaN, tuples and non-string keys would change in JSON.
        for value in (float('nan'), {1: 'a'}, (1, 2), datetime(2026, 1, 1)):
            record = self.write(value, f'v{id(value)}')
            self.assertEqual(record['kind'], 'pickle', value)
        back = worker.read_input(self.write({1: 'a'}, 'k'))
        self.assertEqual(back, {1: 'a'})

    def test_an_upstream_with_several_outputs_arrives_as_a_list(self):
        first = self.write(1, 'a')
        second = self.write('two', 'b')
        result = self.run_block('''
            @transformer
            def f(values):
                return {'got': values}
        ''', inputs=[dict(kind='list', items=[first, second])])
        with open(result['outputs'][0]['path']) as file:
            self.assertEqual(json.load(file), {'got': [1, 'two']})


class AsyncBlockTest(WorkerTestCase):
    def test_an_async_block_function_runs_in_a_service(self):
        """An async def block returned its coroutine unrun (upstream #5164)."""
        result = self.run_block('''
            import asyncio
            @transformer
            async def f():
                await asyncio.sleep(0)
                return {'n': 42}
        ''')
        with open(result['outputs'][0]['path']) as file:
            self.assertEqual(json.load(file), {'n': 42})


class ArgumentsTest(WorkerTestCase):
    def test_kwargs_reach_only_functions_that_take_them(self):
        result = self.run_block('''
            @data_loader
            def load(*args, **kwargs):
                return {
                    'date': kwargs['execution_date'].isoformat(),
                    'rows': kwargs['rows'],
                    'configuration': kwargs['configuration'],
                    'block': kwargs['block_uuid'],
                }
        ''', kwargs={'execution_date': '2026-10-10T05:00:00.000Z', 'rows': 3},
            block_type='data_loader')
        with open(result['outputs'][0]['path']) as file:
            self.assertEqual(json.load(file), {
                'date': '2026-10-10T05:00:00', 'rows': 3, 'configuration': {'a': 1},
                'block': 'block',
            })
        result = self.run_block('''
            @data_loader
            def load():
                return 1
        ''', kwargs={'rows': 3}, block_type='data_loader')
        self.assertEqual(len(result['outputs']), 1)

    def test_upstream_outputs_arrive_in_order(self):
        a, b = self.write('a', 'x'), self.write('b', 'y')
        result = self.run_block('''
            @transformer
            def f(first, second):
                return first + second
        ''', inputs=[a, b])
        with open(result['outputs'][0]['path']) as file:
            self.assertEqual(json.load(file), 'ab')


class FailuresTest(WorkerTestCase):
    def assertFails(self, phase, code, text, **kwargs):
        with self.assertRaises(worker.BlockError) as caught:
            self.run_block(code, **kwargs)
        self.assertEqual(caught.exception.phase, phase)
        self.assertIn(text, str(caught.exception))
        return caught.exception

    def test_errors_name_their_phase(self):
        self.assertFails('load', 'def broken(:\n', 'SyntaxError')
        self.assertFails('load', '''
            def f():
                return 1
        ''', 'no function decorated with @transformer')
        error = self.assertFails('run', '''
            @transformer
            def f():
                raise ValueError('bad input')
        ''', 'ValueError: bad input')
        # The traceback starts at the block's code, not at the worker.
        self.assertIn('block.py', error.details)
        self.assertNotIn('worker.py', error.details)

    def test_a_block_can_import_its_decorators(self):
        code = '''
            from mage_ai.data_preparation.decorators import test, transformer

            @transformer
            def f():
                return 1

            @test
            def right(output):
                assert output == {expected}, 'wrong output'
        '''
        self.run_block(code.format(expected=1))
        self.assertFails('test', code.format(expected=2), 'wrong output')

    def test_a_block_without_a_decorated_function_is_not_tried_again(self):
        error = self.assertFails('load', 'def f():\n    return 1\n', 'no function decorated')
        self.assertIs(error.retryable, False)

    def test_a_variable_with_the_name_of_an_input_says_so(self):
        code = '''
            @transformer
            def total(sales, **kwargs):
                return sales

            @test
            def positive(output, **kwargs):
                assert output
        '''
        self.assertFails('run', code, '`sales` is the parameter of total() that receives an '
                         'output', inputs=[self.write(1)], kwargs={'sales': 2026})
        self.assertFails('test', code, '`output` is the parameter of positive()',
                         inputs=[self.write(1)], kwargs={'output': 2026})

    def test_failed_assertions_in_tests_fail_the_block(self):
        self.assertFails('test', '''
            @transformer
            def f():
                return 1

            @test
            def positive(output):
                assert output > 1, 'not positive'
        ''', '1 of 1 tests failed: positive')
        result = self.run_block('''
            @transformer
            def f():
                return 2

            @test
            def positive(output, *args):
                assert output > 1
        ''')
        self.assertEqual(result['tests'], [dict(name='positive', passed=True)])

    def test_unsupported_block_types_are_named(self):
        self.assertFails('load', '''
            @sensor
            def f():
                return True
        ''', 'sensor blocks are not supported', block_type='sensor')


class ProtocolTest(WorkerTestCase):
    def test_requests_get_one_reply_each_and_a_failure_does_not_stop_the_worker(self):
        good = self.block('''
            @transformer
            def f():
                return 1
        ''', name='good')
        bad = self.block('''
            @transformer
            def f():
                raise RuntimeError('boom')
        ''', name='bad')
        out = os.path.join(self.directory, 'out')
        requests = io.StringIO('\n'.join(json.dumps(r) for r in [
            dict(op='run', id='1', block=good, inputs=[], output_dir=out),
            dict(op='run', id='2', block=bad, inputs=[], output_dir=out),
            dict(op='run', id='3', block=good, inputs=[], output_dir=out),
            dict(op='shutdown', id='4'),
        ]) + '\n')
        channel = io.StringIO()
        worker.serve(requests, channel)
        replies = [json.loads(line) for line in channel.getvalue().splitlines()]
        self.assertEqual(
            [r['type'] for r in replies], ['ready', 'result', 'result', 'result', 'bye'],
        )
        self.assertEqual([r.get('ok') for r in replies[1:4]], [True, False, True])
        self.assertEqual(replies[2]['error']['phase'], 'run')

    def test_the_engines_span_is_the_blocks_traceparent_for_that_request_only(self):
        seen = os.path.join(self.directory, 'seen.txt')
        reads = self.block(f'''
            import os

            @transformer
            def f():
                with open({seen!r}, 'a') as file:
                    file.write(os.environ.get('TRACEPARENT', 'none') + '\\n')
        ''', name='reads')
        traceparent = '00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01'
        out = os.path.join(self.directory, 'out')
        requests = io.StringIO('\n'.join(json.dumps(r) for r in [
            dict(op='run', id='1', block=reads, inputs=[], output_dir=out,
                 traceparent=traceparent),
            dict(op='run', id='2', block=reads, inputs=[], output_dir=out),
        ]) + '\n')
        os.environ.pop('TRACEPARENT', None)

        worker.serve(requests, io.StringIO())

        with open(seen) as file:
            self.assertEqual(file.read().split(), [traceparent, 'none'])
        self.assertNotIn('TRACEPARENT', os.environ)


class LeftoversTest(WorkerTestCase):
    """What a block leaves in its process does not reach the next request."""

    def test_a_block_that_replaces_sys_stdout_leaves_the_next_request_the_streams(self):
        replaces = self.block('''
            import io
            import sys

            @transformer
            def f():
                sys.stdout = io.StringIO()
                sys.stderr = io.StringIO()
                return 1
        ''', name='replaces')
        requests = io.StringIO(json.dumps(dict(
            op='run', id='1', block=replaces, inputs=[],
            output_dir=os.path.join(self.directory, 'out'),
        )) + '\n')
        streams = sys.stdout, sys.stderr
        try:
            worker.serve(requests, io.StringIO())
            self.assertIs(sys.stdout, streams[0])
            self.assertIs(sys.stderr, streams[1])
        finally:
            sys.stdout, sys.stderr = streams

    def test_a_closed_stream_only_flushes(self):
        read_fd, write_fd = os.pipe()
        stream = worker._kept_open(write_fd)
        stream.write('before\n')
        stream.close()
        self.assertFalse(stream.closed)
        stream.write('after\n')
        stream.flush()
        os.close(write_fd)
        with os.fdopen(read_fd) as reader:
            self.assertEqual(reader.read(), 'before\nafter\n')

    def test_a_handler_to_the_same_stream_or_file_is_added_once(self):
        logger = logging.getLogger(f'leftovers.{self.id()}')
        self.addCleanup(logger.handlers.clear)
        stream = io.StringIO()
        path = os.path.join(self.directory, 'block.log')
        for _ in range(3):
            worker._add_handler_once(logger, logging.StreamHandler(stream))
            worker._add_handler_once(logger, logging.FileHandler(path))
        # Another stream, or the same handler again, as the logging module allows.
        other = logging.StreamHandler(io.StringIO())
        worker._add_handler_once(logger, other)
        worker._add_handler_once(logger, other)
        self.assertEqual(
            [type(h).__name__ for h in logger.handlers],
            ['StreamHandler', 'FileHandler', 'StreamHandler'],
        )
        logger.warning('once')
        self.assertEqual(stream.getvalue(), 'once\n')
        for handler in logger.handlers:
            handler.close()
        with open(path) as file:
            self.assertEqual(file.read(), 'once\n')


class ChainTest(WorkerTestCase):
    """Consecutive blocks in one worker request, outputs passing in memory."""

    def chain(self, codes, **extra):
        blocks = [self.block(code, name=f'b{i}') for i, code in enumerate(codes)]
        request = dict(
            block=blocks[0], chain=blocks, inputs=[], kwargs={},
            output_dir=os.path.join(self.directory, 'chain'), **extra,
        )
        return worker.run_block(request)

    FIRST = '''
        import pandas as pd

        @transformer
        def first(*args, **kwargs):
            return pd.DataFrame({'a': [1, 2, 3]})
    '''
    SECOND = '''
        @transformer
        def second(frame, *args, **kwargs):
            return frame.assign(b=frame['a'] * 10)

        @test
        def has_b(output, *args):
            assert 'b' in output.columns
    '''

    def test_outputs_pass_in_memory_and_only_the_last_is_written(self):
        result = self.chain([self.FIRST, self.SECOND])
        self.assertEqual([b['block_uuid'] for b in result['blocks']], ['b0', 'b1'])
        self.assertEqual(len(result['outputs']), 1)
        self.assertEqual(pl.read_ipc(result['outputs'][0]['path'])['b'].to_list(), [10, 20, 30])
        self.assertEqual(result['tests'], [dict(name='b1: has_b', passed=True)])
        self.assertNotIn('outputs', result['blocks'][0])
        self.assertFalse(os.path.exists(os.path.join(self.directory, 'chain', 'kept')))

    def test_every_output_is_kept_when_asked(self):
        result = self.chain([self.FIRST, self.SECOND], keep_outputs=True)
        kept = result['blocks'][0]['outputs']
        self.assertEqual(pl.read_ipc(kept[0]['path'])['a'].to_list(), [1, 2, 3])

    def test_blocks_get_what_the_file_between_blocks_gives(self):
        # An object column of strings becomes the str dtype through the file; a chain
        # must give the next block that too, not the object column in memory.
        frame = pd.DataFrame({'text': pd.Series(['x', 'y'], dtype=object), 'n': [1, 2]})
        through_file = worker.read_input(self.write(frame))
        chained = worker._as_exchanged([frame], os.path.join(self.directory, 'x'))[0]
        pd.testing.assert_frame_equal(chained, through_file)
        self.assertNotEqual(chained['text'].dtype, np.dtype('O'))
        # A Polars frame gives the same value from memory, so it is not copied.
        polars_frame = pl.DataFrame({'a': [1]})
        self.assertIs(worker._as_exchanged([polars_frame], self.directory)[0], polars_frame)

    def test_a_failure_names_its_block(self):
        with self.assertRaises(worker.BlockError) as caught:
            self.chain([self.FIRST, '''
                @transformer
                def second(frame, *args, **kwargs):
                    raise ValueError('bad')
            '''])
        self.assertEqual((caught.exception.phase, caught.exception.block_uuid), ('run', 'b1'))
        self.assertIn('ValueError: bad', str(caught.exception))

        with self.assertRaises(worker.BlockError) as caught:
            self.chain(['''
                @transformer
                def first(*args, **kwargs):
                    return 1

                @test
                def big(output, *args):
                    assert output > 5, 'too small'
            ''', self.SECOND])
        self.assertEqual((caught.exception.phase, caught.exception.block_uuid), ('test', 'b0'))


class StreamBatchTest(WorkerTestCase):
    """A stream's transformers run on each batch of messages in a resident worker."""

    def setUp(self):
        super().setUp()
        worker._STREAM_FUNCTIONS.clear()

    def stream(self, chain, messages, kwargs=None):
        return worker.run_stream_batch(dict(chain=chain, messages=messages, kwargs=kwargs or {}))

    def test_each_block_gets_the_previous_blocks_messages(self):
        double = self.block('''
            @transformer
            def f(messages, *args, **kwargs):
                return [dict(m, n=m['n'] * 2) for m in messages]
        ''', name='double')
        keep_big = self.block('''
            import pandas as pd

            @transformer
            def f(messages, **kwargs):
                frame = pd.DataFrame(messages)
                return frame[frame['n'] > kwargs['minimum']]
        ''', name='keep_big')

        result = self.stream([double, keep_big], [{'n': 1}, {'n': 5}], dict(minimum=4))

        self.assertEqual(result['messages'], [{'n': 10}])
        self.assertEqual([b['block_uuid'] for b in result['blocks']], ['double', 'keep_big'])

    def test_top_level_code_runs_once_per_worker(self):
        """Loading a model at the top of a block ran for every batch."""
        counter = os.path.join(self.directory, 'loads')
        block = self.block(f'''
            with open({counter!r}, 'a') as file:
                file.write('x')

            @transformer
            def f(messages):
                return messages
        ''', name='model')

        for _ in range(3):
            self.stream([block], [{'n': 1}])

        with open(counter) as file:
            self.assertEqual(file.read(), 'x')

    def test_polars_none_and_one_message_results(self):
        to_polars = self.block('''
            import polars as pl

            @transformer
            def f(messages):
                return pl.DataFrame(messages).with_columns(m=pl.col('n') + 1)
        ''', name='to_polars')
        one = self.block('''
            @transformer
            def f(messages):
                return {'count': len(messages)}
        ''', name='one')
        nothing = self.block('''
            @transformer
            def f(messages):
                return None
        ''', name='nothing')

        self.assertEqual(self.stream([to_polars], [{'n': 1}])['messages'], [{'n': 1, 'm': 2}])
        self.assertEqual(self.stream([one], [{}, {}])['messages'], [{'count': 2}])
        self.assertEqual(self.stream([nothing, one], [{}])['messages'], [])

    def test_nan_fails_the_block_with_the_field(self):
        """NaN and infinity have no JSON form; they became null without a word."""
        block = self.block('''
            @transformer
            def f(messages):
                return [{'ok': 1.5, 'score': float('nan')}]
        ''', name='nan')

        with self.assertRaises(worker.BlockError) as raised:
            self.stream([block], [{}])

        self.assertIn('messages[0].score', str(raised.exception))
        self.assertEqual(raised.exception.block_uuid, 'nan')

    def test_nan_between_blocks_is_allowed_and_numpy_nan_is_named(self):
        """Only messages leaving the worker are JSON; a block may hand NaN to the next."""
        scores = self.block('''
            @transformer
            def f(messages):
                return [{'score': float('nan')}, {'score': 2.0}]
        ''', name='scores')
        keep = self.block('''
            import math

            @transformer
            def f(messages):
                return [m for m in messages if not math.isnan(m['score'])]
        ''', name='keep')
        numpy_nan = self.block('''
            import numpy as np

            @transformer
            def f(messages):
                return [{'score': np.float32('nan')}]
        ''', name='numpy_nan')

        self.assertEqual(self.stream([scores, keep], [{}])['outputs'], {'keep': [{'score': 2.0}]})
        with self.assertRaises(worker.BlockError) as raised:
            self.stream([numpy_nan], [{}])
        self.assertEqual((raised.exception.phase, raised.exception.block_uuid),
                         ('run', 'numpy_nan'))

    def test_a_message_that_is_not_json_names_its_block(self):
        """A RabbitMQ Payload returned as it came was a worker error naming no block."""
        returns_object = self.block('''
            from types import SimpleNamespace

            @transformer
            def f(messages):
                return [SimpleNamespace(body=b'{}')]
        ''', name='returns_object')

        with self.assertRaises(worker.BlockError) as raised:
            self.stream([returns_object], [{}])

        self.assertEqual((raised.exception.phase, raised.exception.block_uuid),
                         ('run', 'returns_object'))
        self.assertIn('SimpleNamespace is not JSON serializable', str(raised.exception))

    def test_a_block_that_takes_a_dataframe_gets_one_and_returns_one(self):
        """Annotated with pl.DataFrame or pd.DataFrame, a block gets its messages as a table."""
        frame = self.block('''
            import polars as pl

            @transformer
            def f(messages: pl.DataFrame, *args, **kwargs):
                assert isinstance(messages, pl.DataFrame), type(messages)
                return messages.with_columns(double=pl.col('n') * 2)
        ''', name='frame')
        pandas = self.block('''
            import pandas as pd

            @transformer
            def f(messages: pd.DataFrame, *args, **kwargs):
                assert isinstance(messages, pd.DataFrame), type(messages)
                return messages.assign(seen=True)
        ''', name='pandas')

        result = self.stream([frame, pandas], [{'n': 1}, {'n': 2}])

        self.assertEqual(result['messages'], [{'n': 1, 'double': 2, 'seen': True},
                                              {'n': 2, 'double': 4, 'seen': True}])

    def test_nan_in_a_returned_dataframe_names_its_row_and_column(self):
        """Polars writes NaN as null: it is refused, as in a list of messages."""
        block = self.block('''
            import polars as pl

            @transformer
            def f(messages: pl.DataFrame, *args, **kwargs):
                return messages.with_columns(score=pl.Series([1.0, float('nan')]))
        ''', name='nan_frame')

        with self.assertRaises(worker.BlockError) as raised:
            worker._stream_batch(dict(chain=[block], messages=[{'n': 1}, {'n': 2}], kwargs={}))

        self.assertIn('messages[1].score', str(raised.exception))

    def test_a_batch_file_is_read_as_a_table_or_message_by_message(self):
        """The engine writes JSON lines for blocks that take a DataFrame."""
        block = self.block('''
            import polars as pl

            @transformer
            def f(messages: pl.DataFrame, *args, **kwargs):
                return messages
        ''', name='file_frame')
        path = os.path.join(self.directory, 'batch.ndjson')
        with open(path, 'w') as file:
            file.write('{"n": 1}\n{"n": 2}\n')

        result = worker.run_stream_batch(dict(chain=[block], messages=[], messages_file=path,
                                              count=2, kwargs={}))
        self.assertEqual(result['messages'], [{'n': 1}, {'n': 2}])

        with open(path, 'w') as file:
            file.write('{"n": 1}\n"plain text"\n')
        with self.assertRaises(worker.BlockError) as raised:
            worker.run_stream_batch(dict(chain=[block], messages=[], messages_file=path,
                                         count=2, kwargs={}))
        self.assertIn('must be JSON objects', str(raised.exception))
        self.assertEqual(raised.exception.block_uuid, 'file_frame')

    def test_stream_load_says_what_each_block_takes(self):
        frame = self.block('''
            import polars as pl

            @transformer
            def f(messages: pl.DataFrame, *args, **kwargs):
                return messages
        ''', name='takes_frame')
        plain = self.block('''
            @transformer
            def f(messages, *args, **kwargs):
                return messages
        ''', name='takes_list')
        requests = io.StringIO(json.dumps(dict(id='1', op='stream_load',
                                               chain=[frame, plain])) + '\n')
        channel = io.StringIO()

        worker.serve(requests, channel)

        reply = [json.loads(line) for line in channel.getvalue().splitlines()][-1]
        self.assertEqual(reply['inputs'], {'takes_frame': 'polars', 'takes_list': 'messages'})

    def test_event_hubs_messages_reach_the_block_as_mage_hands_them(self):
        block = self.block('''
            @transformer
            def f(messages, *args, **kwargs):
                return [dict(seen=m['data']) for m in messages]
        ''', name='hubs')

        result = worker.run_stream_batch(dict(chain=[block], messages=['{"a": 1}', 'text'],
                                              message_shape='event_hub', kwargs={}))

        self.assertEqual(result['messages'], [dict(seen='{"a": 1}'), dict(seen='text')])

    def test_raw_messages_reach_the_block_as_bytes(self):
        """Mage's RAW_VALUE: the engine sends each message's bytes as base64."""
        block = self.block('''
            @transformer
            def f(messages, *args, **kwargs):
                return [dict(kind=type(m).__name__, size=len(m)) for m in messages]
        ''', name='raw')

        result = worker.run_stream_batch(dict(chain=[block], messages=['AP8=', ''],
                                              message_shape='raw', kwargs={}))

        self.assertEqual(result['messages'], [dict(kind='bytes', size=2),
                                              dict(kind='bytes', size=0)])

    def test_a_failing_block_is_named(self):
        fails = self.block('''
            @transformer
            def f(messages):
                raise ValueError('bad message')
        ''', name='fails')

        with self.assertRaises(worker.BlockError) as raised:
            self.stream([fails], [{}])

        self.assertEqual(raised.exception.block_uuid, 'fails')
        self.assertEqual(raised.exception.phase, 'run')
        self.assertIn('bad message', str(raised.exception))

    def test_the_serve_loop_routes_stream_requests(self):
        block = self.block('''
            @transformer
            def f(messages):
                return [{'seen': len(messages)}]
        ''', name='seen')
        requests = io.StringIO(json.dumps(dict(
            id='1', op='stream', chain=[block], messages=[1, 2, 3],
        )) + '\n')
        channel = io.StringIO()

        worker.serve(requests, channel)

        replies = [json.loads(line) for line in channel.getvalue().splitlines()]
        self.assertEqual(replies[-1]['outputs'], {'seen': [{'seen': 3}]})
        self.assertNotIn('messages', replies[-1])
        self.assertTrue(replies[-1]['ok'])
        self.assertIsInstance(replies[-1]['rss_bytes'], int)


class StreamIsolationTest(WorkerTestCase):
    """
    With a dead-letter sink, the messages that fail on their own are found and the others
    flow; a code problem (every message failing, a block that does not load) fails the batch.
    """

    def setUp(self):
        super().setUp()
        worker._STREAM_FUNCTIONS.clear()
        self.inverse = self.block('''
            @transformer
            def f(messages):
                return [dict(m, inverse=1 / m['n']) for m in messages]
        ''', name='inverse')

    def stream(self, messages, isolate=True, chain=None):
        return worker.run_stream_batch(dict(
            chain=chain or [self.inverse], messages=messages, isolate=isolate,
        ))

    def test_the_messages_that_fail_on_their_own_are_found_and_the_others_flow(self):
        messages = [{'n': n} for n in (1, 0, 2, 4, 0, 5, 8)]

        result = self.stream(messages)

        self.assertEqual([f['row'] for f in result['failures']], [1, 4])
        self.assertIn('ZeroDivisionError', result['failures'][0]['message'])
        self.assertEqual(result['failures'][0]['block_uuid'], 'inverse')
        self.assertEqual([m['n'] for m in result['outputs']['inverse']], [1, 2, 4, 5, 8])

    def test_every_message_failing_is_a_failure_of_the_batch(self):
        with self.assertRaises(worker.BlockError):
            self.stream([{'n': 0}, {'n': 0}])

    def test_without_isolation_one_message_fails_the_batch(self):
        with self.assertRaises(worker.BlockError):
            self.stream([{'n': 1}, {'n': 0}], isolate=False)

    def test_a_block_that_does_not_load_fails_the_batch(self):
        broken = self.block('this is not python', name='broken')
        with self.assertRaises(worker.BlockError) as caught:
            self.stream([{'n': 1}], chain=[broken])
        self.assertEqual(caught.exception.phase, 'load')


class RabbitmqPayloadTest(WorkerTestCase):
    """A RabbitMQ stream's blocks get Mage's Payload(method, properties, body)."""

    def test_blocks_written_for_mages_rabbitmq_source_run_unchanged(self):
        worker._STREAM_FUNCTIONS.clear()
        block = self.block('''
            import json

            @transformer
            def f(messages):
                return [dict(json.loads(m.body), tag=m.method.delivery_tag,
                             trace=m.properties.headers.get('trace')) for m in messages]
        ''', name='rabbit')

        result = worker.run_stream_batch(dict(
            chain=[block], message_shape='rabbitmq',
            messages=[{'body': '{"id": 1}', 'delivery_tag': 7, 'headers': {'trace': 'x'}},
                      {'body_base64': 'eyJpZCI6IDJ9', 'delivery_tag': 8}],
        ))

        self.assertEqual(result['messages'], [
            dict(id=1, tag=7, trace='x'), dict(id=2, tag=8, trace=None),
        ])


class StreamLoadTest(WorkerTestCase):
    """
    A replaced worker gets a stream's blocks loaded before the stream's next batch, so a model
    loaded at the top of a block does not hold that batch up; every reply carries the worker's
    memory, which the service replaces stream workers on.
    """

    def setUp(self):
        super().setUp()
        worker._STREAM_FUNCTIONS.clear()

    def test_stream_load_runs_top_level_code_once_without_a_batch(self):
        marker = os.path.join(self.directory, 'loads')
        block = self.block(f'''
            with open({marker!r}, 'a') as file:
                file.write('x')

            @transformer
            def f(messages):
                return messages
        ''', name='model')
        requests = io.StringIO('\n'.join(json.dumps(r) for r in [
            dict(id='1', op='stream_load', chain=[block]),
            dict(id='2', op='stream', chain=[block], messages=[1]),
        ]) + '\n')
        channel = io.StringIO()

        worker.serve(requests, channel)

        replies = [json.loads(line) for line in channel.getvalue().splitlines()][1:]
        self.assertEqual(replies[0]['loaded'], ['model'])
        self.assertEqual(replies[1]['outputs'], {'model': [1]})
        with open(marker) as file:
            self.assertEqual(file.read(), 'x')
        self.assertTrue(all(r['rss_bytes'] > 0 for r in replies))


class StreamBroadcastTest(WorkerTestCase):
    """A stream's broadcast values: every block of a batch reads the same, read-only."""

    def setUp(self):
        super().setUp()
        worker._STREAM_FUNCTIONS.clear()

    def test_every_block_of_a_batch_reads_the_same_values_and_cannot_change_them(self):
        flag = dict(self.block('''
            @transformer
            def f(messages, **kwargs):
                broadcast = kwargs['broadcast']
                try:
                    broadcast['threshold'] = 0
                    changed = True
                except TypeError:
                    changed = False
                return [dict(m, high=m['amount'] > broadcast['threshold'], changed=changed,
                             seen=id(broadcast)) for m in messages]
        ''', name='flag'), upstream=[])
        keep = dict(self.block('''
            @transformer
            def f(messages, **kwargs):
                rules = kwargs['broadcast'].get('rules', {})
                return [dict(m, same=m['seen'] == id(kwargs['broadcast']),
                             limit=rules.get('max')) for m in messages if m['high']]
        ''', name='keep'), upstream=['flag'])

        result = worker.run_stream_batch(dict(
            chain=[flag, keep], messages=[{'amount': 5}, {'amount': 50}],
            outputs=['keep'], kwargs={},
            broadcast={'threshold': 10, 'rules': {'max': 3}},
            broadcast_versions={'threshold': 2, 'rules': 1},
        ))

        [message] = result['outputs']['keep']
        self.assertEqual((message['amount'], message['changed'], message['same'],
                          message['limit']), (50, False, True, 3))

    def test_a_stream_without_values_gets_an_empty_mapping(self):
        block = dict(self.block('''
            @transformer
            def f(messages, **kwargs):
                return [dict(m, threshold=kwargs['broadcast'].get('threshold', 1))
                        for m in messages]
        ''', name='plain'), upstream=[])
        result = worker.run_stream_batch(dict(
            chain=[block], messages=[{}], outputs=['plain'], kwargs={},
        ))
        self.assertEqual(result['outputs']['plain'], [{'threshold': 1}])


class StreamBranchesTest(WorkerTestCase):
    """Streams branch: sinks follow different blocks, each fed its upstream's messages."""

    def setUp(self):
        super().setUp()
        worker._STREAM_FUNCTIONS.clear()

    def test_each_branch_gets_its_upstreams_messages(self):
        clean = dict(self.block('''
            @transformer
            def f(messages):
                return [m for m in messages if m['n'] >= 0]
        ''', name='clean'), upstream=[])
        double = dict(self.block('''
            @transformer
            def f(messages):
                return [dict(m, n=m['n'] * 2) for m in messages]
        ''', name='double'), upstream=['clean'])
        count = dict(self.block('''
            @transformer
            def f(messages):
                return {'count': len(messages)}
        ''', name='count'), upstream=['clean'])

        result = worker.run_stream_batch(dict(
            chain=[clean, double, count], messages=[{'n': -1}, {'n': 2}, {'n': 3}],
            outputs=['double', 'count'], kwargs={},
        ))

        self.assertEqual(result['outputs'], {
            'double': [{'n': 4}, {'n': 6}],
            'count': [{'count': 2}],
        })

    def test_a_block_after_an_empty_output_does_not_run_and_joins_are_refused(self):
        nothing = dict(self.block('''
            @transformer
            def f(messages):
                return []
        ''', name='nothing'), upstream=[])
        boom = dict(self.block('''
            @transformer
            def f(messages):
                raise RuntimeError('should not run')
        ''', name='boom'), upstream=['nothing'])
        result = worker.run_stream_batch(dict(
            chain=[nothing, boom], messages=[{}], outputs=['boom'], kwargs={},
        ))
        self.assertEqual(result['outputs'], {'boom': []})

        join = dict(boom, upstream=['nothing', 'other'])
        with self.assertRaisesRegex(worker.BlockError, 'reads 2 blocks'):
            worker.run_stream_batch(dict(chain=[nothing, join], messages=[{}], kwargs={}))


class StreamStateTest(WorkerTestCase):
    """
    Keyed state in stream blocks: the engine sends the values of the batch's keys, the block
    changes them, and only the changes go back; a message that fails changes nothing.
    """

    def setUp(self):
        super().setUp()
        worker._STREAM_FUNCTIONS.clear()
        self.count = self.block('''
            @transformer
            def f(messages, *args, **kwargs):
                state = kwargs['state']
                out = []
                for m in messages:
                    seen = state.get(m['card'], 0) + 1
                    if m.get('fail'):
                        raise ValueError('a bad message')
                    state[m['card']] = seen
                    out.append(dict(m, seen=seen))
                if 'forget' in state:
                    del state['forget']
                return out
        ''', name='count')

    def stream(self, messages, state, isolate=False):
        return worker.run_stream_batch(dict(
            chain=[self.count], messages=messages, isolate=isolate, kwargs={},
            state={'count': state},
        ))

    def test_a_block_reads_and_changes_its_keys_state(self):
        result = self.stream([{'card': 'a'}, {'card': 'a'}, {'card': 'b'}],
                             {'a': 5, 'c': 1, 'forget': 1})
        self.assertEqual([m['seen'] for m in result['outputs']['count']], [6, 7, 1])
        self.assertEqual(result['state_updates'], {'count': {'a': 7, 'b': 1, 'forget': None}})

    def test_a_message_that_fails_on_its_own_leaves_the_state_as_it_was(self):
        result = self.stream([{'card': 'a'}, {'card': 'b', 'fail': True}, {'card': 'a'}],
                             {'a': 1}, isolate=True)
        self.assertEqual([f['row'] for f in result['failures']], [1])
        # a was counted twice, by the messages that ran; b's failed message left no trace.
        self.assertEqual(result['state_updates'], {'count': {'a': 3}})

    def test_a_key_that_is_not_text_finds_what_it_stored_in_the_batch_before(self):
        # The engine's keys are text: 5 is '5' and a missing one 'null'. state.get(5) found
        # nothing in the next batch, and each count started again.
        first = self.stream([{'card': 5}, {'card': None}, {'card': True}], {})
        kept = first['state_updates']['count']
        self.assertEqual(kept, {'5': 1, 'null': 1, 'true': 1})
        second = self.stream([{'card': 5}, {'card': None}, {'card': True}], kept)
        self.assertEqual([m['seen'] for m in second['outputs']['count']], [2, 2, 2])

    def test_splitting_a_batch_copies_only_the_state_it_reads(self):
        # Each attempt copied the state of every key of the batch: 22 attempts for one bad
        # message in 2,000.
        block = self.block('''
            @transformer
            def f(messages, *args, **kwargs):
                state = kwargs['state']
                for m in messages:
                    if m.get('fail'):
                        raise ValueError('a bad message')
                    state[m['card']]['seen'].append(m['n'])
                return messages
        ''', name='count')
        keys = [f'c{n}' for n in range(256)]
        messages = [dict(card=key, n=n, fail=n == 200) for n, key in enumerate(keys)]
        state = {key: {'seen': [-1]} for key in keys}
        with patch.object(worker, '_copied', side_effect=lambda v: copy.deepcopy(v)) as copied:
            result = worker.run_stream_batch(dict(
                chain=[block], messages=messages, isolate=True, kwargs={},
                state={'count': state}))
        self.assertEqual([f['row'] for f in result['failures']], [200])
        updates = result['state_updates']['count']
        self.assertEqual(len(updates), 255)
        self.assertEqual(updates['c7'], {'seen': [-1, 7]})
        self.assertEqual(state['c7'], {'seen': [-1]})
        # The 200 before the bad one, then halves: far from 17 attempts times 256 keys.
        self.assertLess(copied.call_count, 800)

    def test_state_is_a_dict_whose_values_are_the_attempts_own(self):
        original = {'a': [1], 'b': {'n': 1}, 'c': [3]}

        def values():
            return worker.KeyedValues(original)

        reads = {
            'get': lambda s: s.get('a'),
            'item': lambda s: s['a'],
            'items': lambda s: dict(s.items())['a'],
            'values': lambda s: next(iter(s.values())),
            'dict': lambda s: dict(s)['a'],
            'unpacked': lambda s: {**s}['a'],
            'copy': lambda s: s.copy()['a'],
            'copy.copy': lambda s: copy.copy(s)['a'],
            'or': lambda s: (s | {})['a'],
            'ror': lambda s: ({} | s)['a'],
            'setdefault': lambda s: s.setdefault('a', []),
            'pop': lambda s: s.pop('a'),
            'deepcopy': lambda s: copy.deepcopy(s)['a'],
        }
        for name, read in reads.items():
            with self.subTest(name):
                read(values()).append(2)
                self.assertEqual(original, {'a': [1], 'b': {'n': 1}, 'c': [3]})
        state = values()
        self.assertIsInstance(state, dict)
        self.assertEqual(json.loads(json.dumps(state)), original)
        state.popitem()[1].append(4)
        self.assertEqual(original['c'], [3])
        state['a'].append(2)
        state.update({7: 'x'}, d=1)
        state |= {'e': 2}
        self.assertIn(7, state)
        self.assertEqual(state.changes(original),
                         {'a': [1, 2], '7': 'x', 'd': 1, 'e': 2, 'c': None})
        del state[7]
        self.assertNotIn('7', state)

    def test_without_state_there_are_no_state_updates(self):
        plain = self.block('''
            @transformer
            def f(messages, *args, **kwargs):
                return messages
        ''', name='plain')
        result = worker.run_stream_batch(dict(chain=[plain], messages=[{'n': 1}], kwargs={}))
        self.assertNotIn('state_updates', result)


class StreamTimersTest(WorkerTestCase):
    """
    Timers of keyed state: a block sets a time per key; the engine sends the keys whose time
    came, which run once on their own before the batch's messages.
    """

    def setUp(self):
        super().setUp()
        worker._STREAM_FUNCTIONS.clear()
        # Remembers each device's last reading and alerts when one is silent for 60 s.
        self.watch = self.block('''
            @transformer
            def f(messages, *args, **kwargs):
                state, timers = kwargs['state'], kwargs['timers']
                out = [dict(device=key, silent_since=state[key], at=at)
                       for key, at in kwargs['fired'].items()]
                for m in messages:
                    if m.get('fail'):
                        raise ValueError('a bad reading')
                    state[m['device']] = m['at']
                    timers[m['device']] = m['at'] + 60_000
                    out.append(m)
                if kwargs['watermark'] is None:
                    raise ValueError('no watermark')
                return out
        ''', name='watch')

    def stream(self, messages, state=None, timers=None, fired=None, isolate=False,
               chain=None):
        return worker.run_stream_batch(dict(
            chain=chain or [self.watch], messages=messages, isolate=isolate, kwargs={},
            state={'watch': state or {}}, timers={'watch': timers or {}},
            fired={'watch': fired or {}}, watermark=100_000,
        ))

    def test_a_block_sets_timers_and_a_fired_one_runs_once_before_the_messages(self):
        result = self.stream(
            [{'device': 'd1', 'at': 90_000}, {'device': 'd2', 'at': 95_000}],
            state={'d3': 30_000}, timers={'d1': 70_000}, fired={'d3': 90_000},
        )
        self.assertEqual(result['outputs']['watch'], [
            dict(device='d3', silent_since=30_000, at=90_000),
            {'device': 'd1', 'at': 90_000},
            {'device': 'd2', 'at': 95_000},
        ])
        self.assertEqual(result['timer_updates'],
                         {'watch': {'d1': 150_000, 'd2': 155_000}})
        self.assertEqual(result['state_updates'], {'watch': {'d1': 90_000, 'd2': 95_000}})

    def test_a_fired_timer_runs_once_when_a_failing_batch_is_split(self):
        result = self.stream(
            [{'device': 'd1', 'at': 1}, {'device': 'd2', 'fail': True},
             {'device': 'd4', 'at': 2}],
            state={'d3': 30_000}, fired={'d3': 90_000}, isolate=True,
        )
        alerts = [m for m in result['outputs']['watch'] if 'silent_since' in m]
        self.assertEqual(len(alerts), 1)
        self.assertEqual([f['row'] for f in result['failures']], [1])
        # The failed message set no timer.
        self.assertEqual(sorted(result['timer_updates']['watch']), ['d1', 'd4'])

    def test_a_downstream_block_gets_its_fired_timers_when_the_first_sends_nothing(self):
        first = self.block('''
            @transformer
            def f(messages, *args, **kwargs):
                return messages
        ''', name='first')
        watch = dict(self.watch, upstream=['first'])
        result = worker.run_stream_batch(dict(
            chain=[dict(first, upstream=[]), watch], messages=[], kwargs={},
            outputs=['watch'], state={'watch': {'d3': 5}}, timers={'watch': {}},
            fired={'watch': {'d3': 90_000}}, watermark=100_000,
        ))
        self.assertEqual(result['outputs']['watch'],
                         [dict(device='d3', silent_since=5, at=90_000)])

    def test_a_timer_batch_runs_only_the_fired_timers(self):
        # An idle partition's timer batch: no messages, the blocks run once, on the fired keys.
        calls = self.block('''
            @transformer
            def f(messages, *args, **kwargs):
                return [dict(fired=sorted(kwargs['fired']), messages=len(messages))]
        ''', name='calls')
        result = worker.run_stream_batch(dict(
            chain=[calls], messages=[], kwargs={}, state={'calls': {'d3': 5}},
            timers={'calls': {}}, fired={'calls': {'d3': 90_000}}, watermark=100_000,
        ))
        self.assertEqual(result['outputs']['calls'], [dict(fired=['d3'], messages=0)])

    def test_a_timer_must_be_a_time(self):
        bad = self.block('''
            @transformer
            def f(messages, *args, **kwargs):
                kwargs['timers']['d1'] = 'soon'
                return messages
        ''', name='watch')
        with self.assertRaisesRegex(worker.BlockError, 'a timer is a time in milliseconds'):
            self.stream([{'device': 'd1'}], chain=[bad])


class PickledInputsTest(WorkerTestCase):
    """I-20: a Python object crosses between processes as a pickle; when it cannot be read
    back, or an R block gets one, the error says what was returned and what to return."""

    def test_a_pickle_written_by_other_packages_fails_with_what_to_return(self):
        record = dict(kind='pickle', path=os.path.join(self.directory, 'model.pickle'),
                      type='feast.FeatureStore')
        # A pickle of a class this Python does not have.
        with open(record['path'], 'wb') as file:
            file.write(b'\x80\x04\x95\x1b\x00\x00\x00\x00\x00\x00\x00\x8c\x0cmissing_pkg'
                       b'\x94\x8c\x05Thing\x94\x93\x94)\x81\x94.')
        with self.assertRaises(worker.BlockError) as caught:
            worker.read_input(record)
        message = str(caught.exception)
        self.assertEqual(caught.exception.phase, 'input')
        self.assertIn('feast.FeatureStore', message)
        self.assertIn('Return a table (pandas or Polars), JSON values', message)
        self.assertIn('run both blocks in one Python worker', message)

    def test_a_pickle_this_python_can_read_still_passes(self):
        record = self.write(datetime(2024, 1, 1))
        self.assertEqual(record['kind'], 'pickle')
        self.assertEqual(worker.read_input(record), datetime(2024, 1, 1))

    def test_an_r_block_refuses_a_python_object_before_running(self):
        record = self.write(datetime(2024, 1, 1))
        request = dict(inputs=[dict(kind='list', items=[record])])
        with self.assertRaises(worker.BlockError) as caught:
            worker.run_r_block(request, dict(uuid='plot', type='transformer', file='x.R'), [])
        self.assertIn('a Python object R cannot read', str(caught.exception))
        self.assertIn('datetime', str(caught.exception))


class StreamSinkTest(TestCase):
    """op stream_sink: a batch written by MageML's own sink class, made once per worker."""

    def setUp(self):
        super().setUp()
        worker._STREAM_SINKS.clear()
        self.directory = tempfile.mkdtemp()

    def serve(self, requests):
        channel = io.StringIO()
        worker.serve(io.StringIO('\n'.join(json.dumps(r) for r in requests) + '\n'), channel)
        return [json.loads(line) for line in channel.getvalue().splitlines()][1:]

    def test_a_python_sink_writes_each_batch_with_one_instance(self):
        out = os.path.join(self.directory, 'out.jsonl')
        code = os.path.join(self.directory, 'sink.py')
        with open(code, 'w') as file:
            file.write(textwrap.dedent(f'''
                import json
                from mage_ai.streaming.sinks.base_python import BasePythonSink

                @streaming_sink
                class Sink(BasePythonSink):
                    made = 0

                    def init_client(self):
                        type(self).made += 1

                    def batch_write(self, messages):
                        with open({out!r}, 'a') as out:
                            for message in messages:
                                out.write(json.dumps(dict(message, made=type(self).made)) + '\\n')
            '''))
        replies = self.serve([
            dict(op='stream_sink', id='1', block='s', file=code, messages=[{'id': 1}]),
            dict(op='stream_sink', id='2', block='s', file=code, messages=[{'id': 2}, {'id': 3}]),
        ])
        self.assertEqual([r['ok'] for r in replies], [True, True])
        self.assertEqual([r['written'] for r in replies], [1, 2])
        with open(out) as file:
            rows = [json.loads(line) for line in file]
        self.assertEqual(rows, [dict(id=1, made=1), dict(id=2, made=1), dict(id=3, made=1)])

    def test_a_failing_batch_makes_the_sink_again_and_bad_settings_fail_loading(self):
        code = os.path.join(self.directory, 'sink.py')
        with open(code, 'w') as file:
            file.write(textwrap.dedent('''
                from mage_ai.streaming.sinks.base_python import BasePythonSink

                @streaming_sink
                class Sink(BasePythonSink):
                    def batch_write(self, messages):
                        raise RuntimeError('the warehouse is down')
            '''))
        replies = self.serve([
            dict(op='stream_sink', id='1', block='s', file=code, messages=[{'id': 1}]),
            dict(op='stream_sink', id='2', block='x', sink=dict(connector_type='kafka'),
                 messages=[{'id': 1}]),
        ])
        self.assertEqual(replies[0]['error']['phase'], 'run')
        self.assertIn('the warehouse is down', replies[0]['error']['message'])
        self.assertEqual(worker._STREAM_SINKS, {})
        self.assertEqual(replies[1]['error']['phase'], 'load')


class StreamSourceTest(TestCase):
    """op stream_source: a source block's class runs on a worker thread, as in MageML's
    executor; each request takes the messages its handler was given."""

    def setUp(self):
        super().setUp()
        worker._STREAM_SOURCES.clear()
        self.directory = tempfile.mkdtemp()

    def source(self, body):
        path = os.path.join(self.directory, f'source_{len(os.listdir(self.directory))}.py')
        with open(path, 'w') as file:
            file.write(textwrap.dedent(body))
        return path

    def serve(self, requests):
        channel = io.StringIO()
        worker.serve(io.StringIO('\n'.join(json.dumps(r) for r in requests) + '\n'), channel)
        return [json.loads(line) for line in channel.getvalue().splitlines()][1:]

    def test_batches_and_single_messages_reach_the_engine(self):
        batches = self.source('''
            import time
            from mage_ai.streaming.sources.base_python import BasePythonSource

            @streaming_source
            class Numbers(BasePythonSource):
                def batch_read(self, handler):
                    handler([{'id': 1}, {'id': 2}])
                    handler([{'id': 3}])
                    time.sleep(60)
        ''')
        singles = self.source('''
            import time
            from mage_ai.streaming.sources.base import SourceConsumeMethod
            from mage_ai.streaming.sources.base_python import BasePythonSource

            @streaming_source
            class Letters(BasePythonSource):
                consume_method = SourceConsumeMethod.READ

                def read(self, handler):
                    for letter in 'ab':
                        handler({'letter': letter})
                    time.sleep(60)
        ''')
        replies = self.serve([
            dict(op='stream_source', id='1', block='n', file=batches, max_messages=2,
                 wait_ms=2000),
            dict(op='stream_source', id='2', block='n', file=batches, wait_ms=200),
            dict(op='stream_source', id='3', block='l', file=singles, wait_ms=2000),
        ])
        self.assertEqual([r['messages'] for r in replies], [
            [{'id': 1}, {'id': 2}], [{'id': 3}], [{'letter': 'a'}, {'letter': 'b'}],
        ])

    def test_a_source_that_fails_is_reported_after_its_messages(self):
        failing = self.source('''
            from mage_ai.streaming.sources.base_python import BasePythonSource

            @streaming_source
            class Failing(BasePythonSource):
                def batch_read(self, handler):
                    handler([{'id': 1}])
                    raise ConnectionError('the queue went away')
        ''')
        replies = self.serve([
            dict(op='stream_source', id='1', block='f', file=failing, wait_ms=2000),
            dict(op='stream_source', id='2', block='f', file=failing, wait_ms=500),
        ])
        self.assertEqual(replies[0]['messages'], [{'id': 1}])
        self.assertFalse(replies[1]['ok'])
        self.assertIn('the queue went away', replies[1]['error']['message'])
        self.assertEqual(worker._STREAM_SOURCES, {})


class WorkerOutputsThatCrossTest(unittest.TestCase):
    """Q0: outputs a named worker failed to write, and now passes on as they were."""

    def round_trip(self, value):
        import tempfile

        from mage_ai.pipeline_services.runtime import worker

        with tempfile.TemporaryDirectory() as directory:
            record = worker.write_output(value, directory, 0)
            return record['kind'], worker.read_input(record)

    def test_a_dict_nested_2000_deep_crosses(self):
        import functools

        deep = functools.reduce(lambda inner, _: {'x': inner}, range(2000), {})
        kind, back = self.round_trip(deep)
        self.assertEqual(kind, 'pickle')
        self.assertEqual(back, deep)

    def test_a_sparse_frame_crosses(self):
        import pandas as pd

        frame = pd.DataFrame({'s': pd.arrays.SparseArray([0, 0, 1])})
        kind, back = self.round_trip(frame)
        self.assertEqual(kind, 'pickle')
        pd.testing.assert_frame_equal(back, frame)

    def test_a_worker_without_cloudpickle_loads_mageml_s_and_only_that(self):
        # Q1: a worker without cloudpickle failed on objects of a class defined in the block.
        import os
        import subprocess
        import sys
        import tempfile
        from pathlib import Path

        from mage_ai.data_preparation.warm_workers import _cloudpickle_dir

        folder = _cloudpickle_dir()
        self.assertTrue(folder and Path(folder, '__init__.py').is_file(), folder)
        script = '''
import builtins, os, pickle, sys, tempfile
real_import = builtins.__import__
def no_cloudpickle(name, *args, **kwargs):
    if name == 'cloudpickle' and 'cloudpickle' not in sys.modules:
        raise ImportError('this worker has no cloudpickle')
    return real_import(name, *args, **kwargs)
builtins.__import__ = no_cloudpickle
sys.path.insert(0, sys.argv[1])
from mage_ai.pipeline_services.runtime import worker
class Thing:
    def __init__(self, value):
        self.value = value
Thing.__module__ = 'mage_block_not_importable'
directory = tempfile.mkdtemp()
record = worker.write_output([Thing(7)], directory, 0)
loaded = sys.modules['cloudpickle'].__file__
print(record['kind'], loaded.startswith(os.environ['MAGE_WORKER_CLOUDPICKLE']))
'''
        root = str(Path(__file__).resolve().parents[3])
        done = subprocess.run(
            [sys.executable, '-c', script, root], capture_output=True, text=True, timeout=120,
            env=dict(os.environ, MAGE_WORKER_CLOUDPICKLE=folder),
        )
        self.assertEqual(done.returncode, 0, done.stderr)
        self.assertEqual(done.stdout.split(), ['pickle', 'True'])
        # Without MageML's either, the error says what to do.
        done = subprocess.run(
            [sys.executable, '-c', script, root], capture_output=True, text=True, timeout=120,
            env={k: v for k, v in os.environ.items() if k != 'MAGE_WORKER_CLOUDPICKLE'}
            | {'MAGE_WORKER_CLOUDPICKLE': tempfile.gettempdir()},
        )
        self.assertNotEqual(done.returncode, 0)
        self.assertIn('cannot leave its process', done.stderr)

    def test_a_merged_block_reads_tables_with_its_own_workers_libraries(self):
        # A pandas-only worker merged with a Polars one received Polars tables (CI,
        # 2026-12-08): the request names the block's own worker's table libraries.
        import tempfile

        import pandas as pd
        import polars as pl

        from mage_ai.pipeline_services.runtime import worker

        with tempfile.TemporaryDirectory() as directory:
            record = worker.write_output(pl.DataFrame({'a': [1, 2]}), directory, 0)
            (as_is,) = worker._read_inputs(dict(inputs=[record]))
            (pandas_only,) = worker._read_inputs(
                dict(inputs=[record], table_libraries=['pandas', 'pyarrow']))
            frame = worker.write_output(pd.DataFrame({'a': [1, 2]}), directory, 1)
            (polars_only,) = worker._read_inputs(dict(inputs=[frame], table_libraries=['polars']))
        self.assertIsInstance(as_is, pl.DataFrame)
        self.assertIsInstance(pandas_only, pd.DataFrame)
        self.assertEqual(pandas_only['a'].tolist(), [1, 2])
        self.assertIsInstance(polars_only, pl.DataFrame)
        # The restriction ends with the request.
        self.assertIsNone(worker._TABLE_LIBRARIES)

    def test_a_generator_says_to_return_a_list(self):
        from mage_ai.pipeline_services.runtime import worker

        with self.assertRaises(worker.BlockError) as raised:
            self.round_trip(i for i in range(3))
        message = str(raised.exception)
        self.assertIn('list(...)', message)
        self.assertNotIn('cloudpickle', message)

    def test_objects_of_a_class_defined_here_cross_with_cloudpickle(self):
        class Thing:
            def __init__(self, value):
                self.value = value

        kind, back = self.round_trip([Thing(3)])
        self.assertEqual(kind, 'pickle')
        self.assertEqual(back[0].value, 3)

    def test_a_class_defined_here_does_not_cross_to_another_python(self):
        """
        cloudpickle sends such a class with its bytecode, which only the same Python minor
        version runs: a worker on Python 3.12 returned objects of one to MageML on 3.14, and
        MageML's block process crashed (a segmentation fault, three times) when it called
        their __repr__ (Linux campaign).
        """
        from unittest import mock

        class Thing:
            def __repr__(self):
                return 'Thing()'

        other = '3.99' if sys.version_info[:2] != (3, 99) else '3.98'
        with mock.patch.dict(os.environ, {'MAGE_WORKER_MAGEML_PYTHON': other}):
            with self.assertRaises(worker.BlockError) as raised:
                self.round_trip([Thing()])
        message = str(raised.exception)
        self.assertIn(f'Python {other}', message)
        self.assertIn(f'{sys.version_info.major}.{sys.version_info.minor}', message)

    def test_a_class_defined_here_crosses_to_the_same_python(self):
        from unittest import mock

        class Thing:
            def __repr__(self):
                return 'Thing()'

        same = f'{sys.version_info.major}.{sys.version_info.minor}'
        with mock.patch.dict(os.environ, {'MAGE_WORKER_MAGEML_PYTHON': same}):
            kind, back = self.round_trip([Thing()])
        self.assertEqual((kind, repr(back[0])), ('pickle', 'Thing()'))

    def test_a_class_from_mageml_s_python_is_not_loaded_by_another_python(self):
        """
        The other way: a block in MageML's Python returned objects of a class defined in its
        file, and a worker on another Python that has cloudpickle loaded their bytecode and
        died with a segmentation fault (Linux campaign).
        """
        import tempfile
        from unittest import mock

        import cloudpickle

        class Thing:
            def __repr__(self):
                return 'Thing()'

        other = '3.99' if sys.version_info[:2] != (3, 99) else '3.98'
        with tempfile.TemporaryDirectory() as directory:
            path = os.path.join(directory, 'input.pickle')
            with open(path, 'wb') as file:
                cloudpickle.dump([Thing()], file)
            record = dict(kind='pickle', path=path, type='builtins.list')
            with mock.patch.dict(os.environ, {'MAGE_WORKER_MAGEML_PYTHON': other}):
                with self.assertRaises(worker.BlockError) as raised:
                    worker.read_input(record)
            self.assertIn(f'Python {other}', str(raised.exception))
            same = f'{sys.version_info.major}.{sys.version_info.minor}'
            with mock.patch.dict(os.environ, {'MAGE_WORKER_MAGEML_PYTHON': same}):
                self.assertEqual(repr(worker.read_input(record)[0]), 'Thing()')
            # Plain pickles read on any version.
            with open(path, 'wb') as file:
                pickle.dump([1, 2], file)
            with mock.patch.dict(os.environ, {'MAGE_WORKER_MAGEML_PYTHON': other}):
                self.assertEqual(worker.read_input(record), [1, 2])


class LogLevelTest(unittest.TestCase):
    """MAGE_SERVICE_LOG_LEVEL=debug stopped the worker at start (I-1040)."""

    def test_any_case_is_a_level_and_an_unknown_value_logs_at_info(self):
        self.assertEqual(worker.log_level('debug'), ('DEBUG', None))
        self.assertEqual(worker.log_level(' Warn '), ('WARNING', None))
        self.assertEqual(worker.log_level(None), ('INFO', None))
        self.assertEqual(worker.log_level('loud'), ('INFO', 'loud'))

    def test_the_worker_starts_with_a_lower_case_level(self):
        from unittest import mock

        environment = {'MAGE_SERVICE_LOG_LEVEL': 'debug', 'MAGE_REPO_PATH': ''}
        with mock.patch.dict(os.environ, environment), \
                mock.patch.object(worker, '_kept_open', side_effect=[sys.stdout, sys.stderr]), \
                mock.patch.object(worker, '_end_with_parent'), \
                mock.patch.object(worker, 'serve') as serve, \
                mock.patch.object(logging, 'basicConfig') as basic_config, \
                mock.patch.object(logging.Logger, 'addHandler', logging.Logger.addHandler):
            worker.main()
        self.assertEqual(basic_config.call_args.kwargs['level'], 'DEBUG')
        serve.assert_called_once()

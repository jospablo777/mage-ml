"""
Data files of the project as Column Atlas sources (mage_ai/column_atlas/files.py, F1):
path checks, the conversion of text files in a process of their own, the cache (names by
file generation, budget, one conversion at a time across servers), the errors a reader
sees, and the endpoint.
"""
import os
import shutil
import tempfile
import threading
import time
from pathlib import Path
from unittest.mock import patch

from mage_ai.api.operations.base import BaseOperation
from mage_ai.api.operations.constants import OperationType
from mage_ai.column_atlas import files
from mage_ai.column_atlas.errors import AtlasInvalidRequest, AtlasUnavailable
from mage_ai.column_atlas.pool import WorkerPool
from mage_ai.column_atlas.service import ColumnAtlasService
from mage_ai.orchestration.db.models.oauth import Role
from mage_ai.tests.base_test import AsyncDBTestCase, DBTestCase, TestCase
from mage_ai.tests.factory import create_user

CSV = 'id,amount,name\n1,14.5,Ana\n2,,"Lopez, Jr."\n3,-0.25,Bo\n'


def counting_convert(connection, source, target, threads, memory, *rest):
    # Two servers converting one file: each conversion leaves a line.
    with open(f'{source}.count', 'a') as file:
        file.write(f'{os.getpid()}\n')
    time.sleep(1)
    files._convert_process(connection, source, target, threads, memory, *rest)


def slow_convert(connection, source, target, threads, memory, *rest):
    time.sleep(30)


def dying_convert(connection, source, target, threads, memory, *rest):
    os._exit(9)


def wait_ready(converter, path, seconds=60):
    deadline = time.monotonic() + seconds
    while True:
        try:
            return converter.ready(path, os.stat(path))
        except files.AtlasReading:
            if time.monotonic() > deadline:
                raise
            time.sleep(0.2)


class ConverterTest(TestCase):
    def setUp(self):
        super().setUp()
        self.folder = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.folder, True)
        self.data = self.folder / 'data'
        self.data.mkdir()
        self.cache = self.folder / 'cache'

    def converter(self, **kwargs):
        settings = dict(budget_bytes=2 ** 30, timeout_seconds=60)
        settings.update(kwargs)
        return files.Converter(self.cache, **settings)

    def write(self, name, text, encoding='utf-8'):
        path = self.data / name
        path.write_bytes(text.encode(encoding) if isinstance(text, str) else text)
        return str(path)

    def test_a_csv_is_read_once_then_served_from_the_cache(self):
        path = self.write('orders.csv', CSV)
        converter = self.converter()
        with self.assertRaises(files.AtlasReading) as reading:
            converter.ready(path, os.stat(path))
        self.assertEqual(reading.exception.result()['state'], 'reading')
        self.assertEqual(reading.exception.result()['bytes'], len(CSV))
        target, note = wait_ready(converter, path)
        self.assertIsNone(note)
        self.assertTrue(target.endswith('.parquet'))
        self.assertTrue(target.startswith(str(self.cache)))
        import pyarrow.parquet as pq

        table = pq.read_table(target)
        self.assertEqual(table.column_names, ['id', 'amount', 'name'])
        self.assertEqual(table.column('name').to_pylist(), ['Ana', 'Lopez, Jr.', 'Bo'])
        # Nothing half-written left behind.
        self.assertEqual(sorted(p.suffix for p in self.cache.iterdir()), ['.lock', '.parquet'])
        self.assertEqual(converter.ready(path, os.stat(path)), (target, None))

    def test_compressed_files_and_workbooks_convert_and_say_their_sheet(self):
        import gzip

        import pyarrow.parquet as pq

        converter = self.converter()
        path = self.write('orders.csv.gz', gzip.compress(CSV.encode()))
        target, note = wait_ready(converter, path)
        self.assertIsNone(note)
        self.assertEqual(pq.read_table(target).column('id').to_pylist(), [1, 2, 3])
        # No decompressed copy is left in the cache.
        self.assertFalse([p for p in self.cache.iterdir() if p.suffix in ('.plain', '.jsonl')])

        workbook = (Path(__file__).resolve().parents[3] / 'rust' / 'column_atlas' / 'tests'
                    / 'fixtures' / 'sheets.xlsx')
        path = self.write('orders.xlsx', workbook.read_bytes())
        target, note = wait_ready(converter, path)
        self.assertEqual(note, 'Sheet orders, the first of 2 (orders, notes)')
        self.assertEqual(pq.read_table(target).column('order_id').to_pylist(), [1, 2, 3])
        # Served again with its note.
        self.assertEqual(converter.ready(path, os.stat(path)), (target, note))

    def test_a_file_that_decompresses_past_the_cache_is_refused(self):
        import gzip

        # 4 MB of digits compress to a few kilobytes; the cache holds 1 MB.
        path = self.write('bomb.csv.gz', gzip.compress(b'1' * (4 << 20)))
        converter = self.converter(budget_bytes=2 ** 20)
        with self.assertRaises(AtlasInvalidRequest) as refused:
            wait_ready(converter, path)
        self.assertIn('decompresses to more than 1 MB', str(refused.exception))
        self.assertFalse([p for p in self.cache.iterdir() if p.suffix == '.plain'])

    def test_notes_say_text_columns_and_the_sheet(self):
        self.assertIsNone(files._note({}))
        self.assertIsNone(files._note(dict(sheet='a', sheets=['a'])))
        self.assertEqual(
            files._note(dict(as_text='a late N/A', sheet='a', sheets=['a', 'b'])),
            'Every column was read as text: a late N/A. Sheet a, the first of 2 (a, b)')

    def test_a_changed_file_is_read_again_and_its_old_copy_deleted(self):
        path = self.write('orders.csv', CSV)
        converter = self.converter()
        first, _ = wait_ready(converter, path)
        time.sleep(0.01)
        self.write('orders.csv', CSV + '4,1.0,Cy\n')
        second, _ = wait_ready(converter, path)
        self.assertNotEqual(first, second)
        self.assertFalse(os.path.exists(first))
        import pyarrow.parquet as pq

        self.assertEqual(pq.read_table(second).num_rows, 4)

    def test_columns_read_as_text_say_why(self):
        rows = ''.join(f'{i}\n' for i in range(10_005))
        path = self.write('late.csv', 'code\n' + rows + 'N/A\n')
        target, note = wait_ready(self.converter(), path)
        self.assertIn('Every column was read as text', note)
        self.assertNotIn(path, note)

    def test_a_file_that_cannot_be_read_keeps_its_error_until_it_changes(self):
        path = self.write('latin.csv', 'name\nJosé\n', encoding='latin-1')
        converter = self.converter()
        with self.assertRaises(AtlasInvalidRequest) as error:
            wait_ready(converter, path)
        self.assertIn('could not be read', str(error.exception))
        self.assertNotIn(str(self.data), str(error.exception))
        # Asked again: the same answer at once, no new conversion.
        with self.assertRaises(AtlasInvalidRequest):
            converter.ready(path, os.stat(path))
        self.assertEqual(converter.jobs, {})
        time.sleep(0.01)
        self.write('latin.csv', 'name\nJose\n')
        wait_ready(converter, path)

    def test_a_file_larger_than_the_cache_is_refused_by_name(self):
        path = self.write('big.csv', CSV)
        with self.assertRaisesRegex(AtlasInvalidRequest, 'MAGE_COLUMN_ATLAS_FILE_CACHE_MB'):
            self.converter(budget_bytes=10).ready(path, os.stat(path))

    def test_the_least_recently_used_copies_leave_for_a_new_one(self):
        converter = self.converter()
        paths = [self.write(f'f{i}.csv', CSV * 200) for i in range(3)]
        targets = [wait_ready(converter, p)[0] for p in paths]
        size = os.path.getsize(targets[0])
        # Room for about two copies; the first one is the oldest used.
        os.utime(targets[0], (time.time() - 100, time.time() - 100))
        converter.budget_bytes = size * 2 + len(CSV * 200) + 10
        wait_ready(converter, self.write('f3.csv', CSV * 201))
        self.assertFalse(os.path.exists(targets[0]))
        self.assertTrue(os.path.exists(targets[2]))

    def test_copies_unused_for_weeks_are_deleted(self):
        converter = self.converter()
        old_target, _ = wait_ready(converter, self.write('old.csv', CSV))
        old_error = self.cache / 'gone-1-1.error'
        old_error.write_text('x')
        long_ago = time.time() - (files.IDLE_DAYS + 1) * 86400
        for path in self.cache.iterdir():
            os.utime(path, (long_ago, long_ago))
        wait_ready(converter, self.write('new.csv', CSV))
        self.assertFalse(os.path.exists(old_target))
        self.assertFalse(old_error.exists())
        self.assertEqual(len(list(self.cache.glob('*.parquet'))), 1)

    def test_a_conversion_past_its_deadline_is_stopped_and_said(self):
        path = self.write('slow.csv', CSV)
        converter = self.converter(timeout_seconds=1, target=slow_convert)
        with self.assertRaisesRegex(AtlasInvalidRequest,
                                    'longer than 1 seconds.*CONVERT_TIMEOUT_SECONDS'):
            wait_ready(converter, path, seconds=30)
        self.assertEqual(list(self.cache.glob('*.parquet')), [])

    def test_a_conversion_that_dies_is_said(self):
        path = self.write('dies.csv', CSV)
        converter = self.converter(target=dying_convert)
        with self.assertRaisesRegex(AtlasInvalidRequest, 'out of memory or killed'):
            wait_ready(converter, path, seconds=30)
        # Tried again after a while, not at every poll.
        converter.recent_failures = {k: (v[0] - files.RETRY_SECONDS, v[1])
                                     for k, v in converter.recent_failures.items()}
        converter.target = files._convert_process
        wait_ready(converter, path)

    def test_two_servers_convert_one_file_once(self):
        path = self.write('shared.csv', CSV)
        first = self.converter(target=counting_convert)
        second = self.converter(target=counting_convert)
        for converter in (first, second):
            with self.assertRaises(files.AtlasReading):
                converter.ready(path, os.stat(path))
        self.assertEqual(wait_ready(first, path), wait_ready(second, path))
        self.assertEqual(len(Path(f'{path}.count').read_text().split()), 1)


class SourceTest(DBTestCase):
    def setUp(self):
        super().setUp()
        self.data = Path(self.repo_path, 'f1_data')
        self.data.mkdir(exist_ok=True)
        self.addCleanup(shutil.rmtree, self.data, True)

    def test_data_files_by_extension(self):
        for name in ('a.csv', 'a.CSV.GZ', 'a.tsv.zst', 'a.json', 'a.jsonl.gzip', 'a.xlsx',
                     'a.ods', 'a.parquet', 'a.feather'):
            with self.subTest(name):
                self.assertTrue(files.is_data_file(name))
        for name in ('a.txt', 'a.gz', 'a.parquet.gz', 'a.xlsx.gz', 'a.py'):
            with self.subTest(name):
                self.assertFalse(files.is_data_file(name))

    def test_paths_are_checked(self):
        for payload in (dict(file_path='../x.csv'), dict(file_path='a/../../x.csv'),
                        dict(file_path='x.txt'), dict(file_path=''),
                        dict(file_path='a\x00.csv'), dict(file_path='a' * 2000 + '.csv'),
                        dict(file_path=3), None):
            with self.subTest(payload=payload), self.assertRaises(AtlasInvalidRequest):
                files.parse_file_source(payload)
        self.assertEqual(files.parse_file_source(dict(file_path='data/x.CSV')).file_path,
                         'data/x.CSV')

    def test_a_parquet_file_is_read_as_it_is(self):
        import pandas as pd

        pd.DataFrame(dict(a=[1, 2])).to_parquet(self.data / 'out.parquet')
        resolved = files.resolve(files.FileSource('f1_data/out.parquet'))
        self.assertEqual(resolved.path, os.path.realpath(self.data / 'out.parquet'))
        self.assertEqual(resolved.label, 'out.parquet')

    def test_a_folder_of_parquet_files_is_one_table(self):
        import json

        import pandas as pd
        from column_atlas_native import NativeTable

        for year, ids in ((2025, [1, 2]), (2026, [3])):
            folder = self.data / 'sales' / f'year={year}'
            folder.mkdir(parents=True)
            pd.DataFrame(dict(id=ids)).to_parquet(folder / 'part-0.parquet')
        (self.data / 'sales' / '_SUCCESS').write_text('')
        source = files.parse_file_source(dict(file_path='f1_data/sales/'))
        resolved = files.resolve(source)
        self.assertEqual(resolved.path, os.path.realpath(self.data / 'sales'))
        self.assertEqual(resolved.label, 'sales')
        metadata = json.loads(NativeTable(resolved.path).metadata())
        self.assertEqual(metadata['row_count'], 3)
        self.assertEqual([c['name'] for c in metadata['columns']], ['id', 'year'])
        # A new partition is a new generation: the table is read again.
        folder = self.data / 'sales' / 'year=2027'
        folder.mkdir()
        pd.DataFrame(dict(id=[4])).to_parquet(folder / 'part-0.parquet')
        self.assertNotEqual(files.resolve(source).generation, resolved.generation)

        (self.data / 'empty').mkdir()
        with self.assertRaises(AtlasInvalidRequest):
            files.resolve(files.FileSource('f1_data/empty/'))
        # Without the slash, a folder is not a file source.
        with self.assertRaises(AtlasInvalidRequest):
            files.parse_file_source(dict(file_path='f1_data/sales'))

    def test_files_outside_the_project_or_missing_are_not_found(self):
        outside = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, outside, True)
        (outside / 'secret.csv').write_text('a\n1\n')
        os.symlink(outside / 'secret.csv', self.data / 'link.csv')
        (self.data / 'folder.csv').mkdir()
        for path in ('f1_data/link.csv', 'f1_data/missing.csv', 'f1_data/folder.csv',
                     str(outside / 'secret.csv')):
            with self.subTest(path=path), self.assertRaises(AtlasUnavailable):
                files.resolve(files.FileSource(path))


class EndpointTest(AsyncDBTestCase):
    async def query(self, user, **payload):
        return await BaseOperation(
            action=OperationType.CREATE,
            payload=dict(column_atlas_query=payload),
            resource='column_atlas_queries',
            user=user,
        ).execute()

    async def test_a_csv_of_the_project_opens_in_column_atlas(self):
        data = Path(self.repo_path, 'f1_endpoint')
        data.mkdir(exist_ok=True)
        self.addCleanup(shutil.rmtree, data, True)
        (data / 'orders.csv').write_text(CSV)
        cache = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, cache, True)
        Role.create_default_roles()
        viewer = create_user(roles_new=[Role.get_role('Viewer')])
        pool = WorkerPool(workers=1, timeout_seconds=60)
        self.addCleanup(pool.close)
        source = dict(file_path='f1_endpoint/orders.csv')
        converter = files.Converter(cache, budget_bytes=2 ** 30, timeout_seconds=60)
        # The conversion waits for the early query: a CSV this small was converted before it
        # on a fast runner, which answered the count instead of asking to wait (CI, 3.14).
        released = threading.Event()
        convert = converter._convert

        def convert_when_released(*args):
            released.wait(30)
            convert(*args)

        converter._convert = convert_when_released
        self.addCleanup(released.set)
        with patch('mage_ai.column_atlas.service._service', ColumnAtlasService(pool)), \
                patch('mage_ai.column_atlas.files._converter', converter):
            first = await self.query(viewer, action='metadata', source=source)
            self.assertNotIn('error', first, first.get('error'))
            self.assertEqual(first['column_atlas_query']['result']['state'], 'reading')
            # Other actions wait for the file.
            early = await self.query(viewer, action='count', source=source)
            self.assertEqual(early['error']['code'], 409)
            released.set()
            deadline = time.monotonic() + 60
            while True:
                answer = await self.query(viewer, action='metadata', source=source)
                result = answer['column_atlas_query']['result']
                if result.get('state') != 'reading' or time.monotonic() > deadline:
                    break
                await asyncio_sleep(0.2)
            self.assertEqual([c['name'] for c in result['columns']], ['id', 'amount', 'name'])
            self.assertEqual(result['label'], 'orders.csv')
            # The file's own size, for the view (its copy is smaller).
            self.assertEqual(result['file_bytes'], len(CSV))
            self.assertNotIn(self.repo_path, str(answer))
            count = await self.query(viewer, action='count', source=source,
                                     view=dict(filters=[dict(column_id=1, op='is_null')]))
            self.assertEqual(count['column_atlas_query']['result']['row_count'], 1)
            anonymous = await self.query(None, action='metadata', source=source)
            outside = await self.query(viewer, action='metadata',
                                       source=dict(file_path='../etc/passwd.csv'))
        self.assertEqual(anonymous['error']['code'], 403)
        self.assertEqual(outside['error']['code'], 400)


async def asyncio_sleep(seconds):
    import asyncio

    await asyncio.sleep(seconds)

import asyncio
import os
import shutil
import stat

from mage_ai.shared.io import chmod, safe_write, safe_write_async
from mage_ai.tests.base_test import TestCase


class IOTests(TestCase):
    def test_chmod(self):
        path = 'test_io'
        file = 'test_chmod'
        file_path = os.path.join(path, file)

        os.mkdir(path)
        with open(file_path, 'w') as fp:
            fp.write('MESSAGE1')

        target_mode = stat.S_IRWXU
        chmod(file_path, target_mode)

        # checks whether the permission bits target_mode are set in current_mode
        # current_mode & target_mode will keep only those bits which are true for both expressions
        self.assertTrue(os.stat(path).st_mode & target_mode == target_mode)
        self.assertTrue(os.stat(file_path).st_mode & target_mode == target_mode)

        os.remove(file_path)
        os.rmdir(path)

    def test_chmod_on_a_folder_leaves_its_files_without_execute_unless_they_had_it(self):
        import tempfile

        folder = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, folder, True)
        os.makedirs(os.path.join(folder, 'sub'))
        data = os.path.join(folder, 'sub', 'metadata.yaml')
        script = os.path.join(folder, 'run.sh')
        for path in (data, script):
            with open(path, 'w') as fp:
                fp.write('x')
        os.chmod(data, 0o600)
        os.chmod(script, 0o700)

        chmod(folder, stat.S_IRWXU)

        self.assertEqual(os.stat(data).st_mode & 0o777, 0o600)
        self.assertEqual(os.stat(script).st_mode & 0o100, 0o100)
        self.assertEqual(os.stat(os.path.join(folder, 'sub')).st_mode & 0o700, 0o700)

    def test_safe_write(self):
        file_path = 'test_file_write'
        with open(file_path, 'w') as fp:
            fp.write('MESSAGE1')

        safe_write(file_path, 'MESSAGE2')
        with open(file_path, 'r') as fp:
            self.assertEqual(fp.read(), 'MESSAGE2')

        def write_func(fp, content):
            raise Exception('Fail to write')

        with self.assertRaises(Exception) as err:
            safe_write(file_path, 'MESSAGE3', write_func=write_func)
            self.assertTrue('Fail to write' in str(err.exception))
        with open(file_path, 'r') as fp:
            self.assertEqual(fp.read(), 'MESSAGE2')
        os.remove(file_path)

    def test_safe_write_sync(self):
        file_path = 'test_file_write_2'
        with open(file_path, 'w') as fp:
            fp.write('MESSAGE1')

        try:
            asyncio.run(safe_write_async(file_path, 'MESSAGE2'))
            with open(file_path, 'r') as fp:
                self.assertEqual(fp.read(), 'MESSAGE2')

            async def write_func_async(fp, content):
                raise Exception('Fail to write async')

            with self.assertRaises(Exception) as err:
                asyncio.run(safe_write_async(file_path, 'MESSAGE3', write_func=write_func_async))
                self.assertTrue('Fail to write async' in str(err.exception))
            with open(file_path, 'r') as fp:
                self.assertEqual(fp.read(), 'MESSAGE2')
        except RuntimeError as err:
            print(f'[WARNING] IOTests.test_safe_write_sync: {err}')
        os.remove(file_path)


class AtomicWriteTest(TestCase):
    """safe_write renames a complete new file over the target (I-927)."""

    def setUp(self):
        import tempfile

        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.folder = folder.name

    def test_a_reader_never_sees_an_empty_or_partial_file(self):
        import threading

        from mage_ai.shared.io import safe_write

        path = os.path.join(self.folder, 'metadata.yaml')
        contents = [f'name: p{i}\nblocks: [{", ".join(str(j) for j in range(300))}]\n'
                    for i in range(2)]
        safe_write(path, contents[0])
        seen, stop = set(), threading.Event()

        def write():
            for i in range(400):
                safe_write(path, contents[i % 2])
            stop.set()

        def read():
            while not stop.is_set():
                with open(path, encoding='utf-8') as file:
                    seen.add(file.read())

        threads = [threading.Thread(target=write), threading.Thread(target=write),
                   threading.Thread(target=read), threading.Thread(target=read)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        self.assertEqual(seen - set(contents), set())
        self.assertEqual([n for n in os.listdir(self.folder) if n != 'metadata.yaml'], [])

    def test_permissions_symlinks_appends_and_failures(self):
        from mage_ai.shared.io import safe_write

        path = os.path.join(self.folder, 'a.txt')
        safe_write(path, 'one\n')
        os.chmod(path, 0o640)
        safe_write(path, 'two\n')
        self.assertEqual(oct(os.stat(path).st_mode & 0o777), '0o640')
        safe_write(path, 'three\n', write_mode='a')
        with open(path, encoding='utf-8') as file:
            self.assertEqual(file.read(), 'two\nthree\n')

        link = os.path.join(self.folder, 'link.txt')
        os.symlink(path, link)
        safe_write(link, 'through the link\n')
        self.assertTrue(os.path.islink(link))
        with open(path, encoding='utf-8') as file:
            self.assertEqual(file.read(), 'through the link\n')

        def failing(fp, content):
            fp.write('half')
            raise ValueError('disk full')

        with self.assertRaises(ValueError):
            safe_write(path, 'x', write_func=failing)
        with open(path, encoding='utf-8') as file:
            self.assertEqual(file.read(), 'through the link\n')
        self.assertEqual(sorted(os.listdir(self.folder)), ['a.txt', 'link.txt'])

    def test_the_async_write_is_atomic_too(self):
        import asyncio

        from mage_ai.shared.io import safe_write_async

        path = os.path.join(self.folder, 'b.txt')
        asyncio.run(safe_write_async(path, 'async\n'))
        with open(path, encoding='utf-8') as file:
            self.assertEqual(file.read(), 'async\n')
        self.assertEqual(os.listdir(self.folder), ['b.txt'])

    def test_a_write_in_progress_is_named_so_folder_walkers_skip_it(self):
        from unittest.mock import patch

        from mage_ai.shared.io import is_partial_write, safe_write

        path = os.path.join(self.folder, 'metadata.yaml')
        seen = []
        real_replace = os.replace

        def look(source, target):
            seen.extend(os.listdir(self.folder))
            real_replace(source, target)

        with patch('mage_ai.shared.io.os.replace', side_effect=look):
            safe_write(path, 'a: 1\n')
        partial = [name for name in seen if name != 'metadata.yaml']
        self.assertEqual(len(partial), 1)
        self.assertTrue(is_partial_write(partial[0]))
        self.assertTrue(is_partial_write(os.path.join('/x', partial[0])))
        for name in ('metadata.yaml', '.gitignore', 'a.writing', '.mage'):
            self.assertFalse(is_partial_write(name), name)


class LongFileNameTest(TestCase):
    def test_a_file_whose_name_is_near_the_limit_is_written(self):
        # The temporary file is named after the target: a block whose name took 240 of the
        # 255 bytes a name can have was created, and its code could never be saved
        # ("File name too long" for the temporary name).
        import tempfile

        from mage_ai.shared.io import is_partial_write, safe_write

        folder = tempfile.mkdtemp()
        self.addCleanup(__import__('shutil').rmtree, folder, True)
        for name in ('b' * 252 + '.py', 'é' * 126 + '.py'):
            path = os.path.join(folder, name)
            safe_write(path, 'content')
            with open(path) as file:
                self.assertEqual(file.read(), 'content')
        self.assertEqual([n for n in os.listdir(folder) if is_partial_write(n)], [])

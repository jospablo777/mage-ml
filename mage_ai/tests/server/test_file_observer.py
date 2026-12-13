"""
The server reloads settings when metadata.yaml changes, however it is saved: in place, by
MageML's own atomic save (a new file renamed over it, I-927 and I-929), or by an editor that
saves the same way. The watch on the file itself saw none of the renames, and on macOS
nothing at all (I-931).
"""
import os
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

from mage_ai.server.file_observer import watch_metadata
from mage_ai.shared.io import safe_write


class MetadataWatchTest(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.metadata_file = os.path.join(folder.name, 'metadata.yaml')
        with open(self.metadata_file, 'w', encoding='utf-8') as file:
            file.write('project_uuid: before\n')
        with open(os.path.join(folder.name, 'other.yaml'), 'w', encoding='utf-8') as file:
            file.write('a: 1\n')
        self.folder = folder.name
        self.reloads = []
        self.reloaded = threading.Event()

        def reload():
            self.reloads.append(time.monotonic())
            self.reloaded.set()

        patcher = patch(
            'mage_ai.server.file_observer.update_settings_on_metadata_change',
            side_effect=reload,
        )
        patcher.start()
        self.addCleanup(patcher.stop)
        observer = watch_metadata(self.metadata_file)

        def stop():
            observer.stop()
            observer.join(timeout=10)

        self.addCleanup(stop)
        # FSEvents starts reporting a moment after the stream starts.
        time.sleep(1)

    def assert_reloaded_after(self, change):
        self.reloaded.clear()
        change()
        self.assertTrue(self.reloaded.wait(timeout=10), 'settings were not reloaded')
        # Let the events of this change arrive before the next one starts.
        time.sleep(0.5)

    def test_every_kind_of_save_reloads_the_settings(self):
        def in_place():
            with open(self.metadata_file, 'w', encoding='utf-8') as file:
                file.write('project_uuid: in_place\n')

        def mage_save():
            safe_write(self.metadata_file, 'project_uuid: atomic\n')

        def editor_rename():
            temporary = os.path.join(self.folder, '.metadata.yaml.swp')
            with open(temporary, 'w', encoding='utf-8') as file:
                file.write('project_uuid: editor\n')
            os.replace(temporary, self.metadata_file)

        for change in (in_place, mage_save, editor_rename, mage_save, in_place):
            with self.subTest(change.__name__):
                self.assert_reloaded_after(change)

    def test_other_files_and_reads_do_not_reload(self):
        self.reloaded.clear()
        safe_write(os.path.join(self.folder, 'other.yaml'), 'a: 2\n')
        for _ in range(20):
            with open(self.metadata_file, encoding='utf-8') as file:
                file.read()
        self.assertFalse(self.reloaded.wait(timeout=2))


if __name__ == '__main__':
    unittest.main()


class MetadataWatchUnavailableTest(unittest.TestCase):
    def test_no_inotify_instance_left_does_not_stop_the_server(self):
        """With the user's inotify instances used up (editors take many; 128 is a common
        default), watchdog raised OSError and `mage start` exited with a traceback. The
        server starts; changes to metadata.yaml made outside MageML apply on a restart."""
        import errno
        import io
        from contextlib import redirect_stdout

        class Exhausted:
            def schedule(self, *args, **kwargs):
                pass

            def start(self):
                raise OSError(errno.EMFILE, 'inotify instance limit reached')

        with tempfile.TemporaryDirectory() as folder, \
                patch('mage_ai.server.file_observer.Observer', Exhausted), \
                redirect_stdout(io.StringIO()) as printed:
            observer = watch_metadata(os.path.join(folder, 'metadata.yaml'))
        self.assertIsNone(observer)
        self.assertIn('inotify instance limit reached', printed.getvalue())
        self.assertIn('restart', printed.getvalue())

"""
I-1094: run records (a manifest per run, code sets, environments and file contents stored
once) were never removed, and mage storage did not list them. Manifests past the retention
go, then what no remaining manifest refers to.
"""
import json
import os
import tempfile
import time
import unittest
from unittest.mock import patch

from mage_ai.orchestration import run_records
from mage_ai.system.storage import usage

DAY = 86400
NOW = 1_800_000_000.0


class RetentionTest(unittest.TestCase):
    def setUp(self):
        self.folder = tempfile.TemporaryDirectory()
        self.addCleanup(self.folder.cleanup)
        self.root = os.path.join(self.folder.name, run_records.RECORDS_FOLDER)

    def write(self, relative, data, days_old):
        path = os.path.join(self.root, relative)
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, 'w', encoding='utf-8') as file:
            json.dump(data, file)
        os.utime(path, (NOW - days_old * DAY, NOW - days_old * DAY))
        return path

    def records(self):
        """An old run on code set c-old (blob b-old, b-shared), a recent run on c-new (blobs
        b-new, b-shared), and an unreferenced but recent blob of a run being recorded."""
        self.write('code/c-old.json', dict(format=run_records.CODE_FORMAT,
                                           files={'a.py': 'b-old', 'b.py': 'b-shared'}), 40)
        self.write('code/c-new.json', dict(format=run_records.CODE_FORMAT,
                                           files={'a.py': 'b-new', 'b.py': 'b-shared'}), 2)
        for blob, days in (('b-old', 40), ('b-shared', 40), ('b-new', 2), ('b-writing', 0)):
            self.write(f'blobs/{blob[:2]}/{blob}.json', dict(content=blob), days)
        self.write('environments/e-old.json', {}, 40)
        self.write('environments/e-new.json', {}, 2)
        self.write('runs/p/1/1.json', dict(code=dict(digest='c-old'),
                                           environment=dict(digest='e-old')), 40)
        self.write('runs/p/2/1.json', dict(code=dict(digest='c-new'),
                                           environment=dict(digest='e-new')), 2)

    def exists(self, relative):
        return os.path.exists(os.path.join(self.root, relative))

    def test_old_runs_go_with_what_only_they_used(self):
        self.records()
        report = run_records.prune(self.root, 30, now=NOW)
        self.assertEqual((report['manifests'], report['code'], report['environments'],
                          report['blobs']), (1, 1, 1, 1))
        self.assertFalse(self.exists('runs/p/1'))
        self.assertFalse(self.exists('code/c-old.json'))
        self.assertFalse(self.exists('blobs/b-/b-old.json'))
        self.assertFalse(self.exists('environments/e-old.json'))
        for kept in ('runs/p/2/1.json', 'code/c-new.json', 'blobs/b-/b-new.json',
                     'blobs/b-/b-shared.json', 'blobs/b-/b-writing.json',
                     'environments/e-new.json'):
            self.assertTrue(self.exists(kept), kept)

    def test_a_dry_run_counts_and_removes_nothing(self):
        self.records()
        report = run_records.prune(self.root, 30, dry_run=True, now=NOW)
        self.assertEqual(report['manifests'], 1)
        self.assertGreater(report['bytes'], 0)
        self.assertTrue(self.exists('runs/p/1/1.json'))
        self.assertFalse(self.exists(run_records.GENERATION_FILE))

    def test_a_prune_makes_processes_forget_which_contents_exist(self):
        self.records()
        before = run_records._known_key(self.root)
        run_records.prune(self.root, 30, now=NOW)
        self.assertNotEqual(run_records._known_key(self.root), before)

    def test_contents_of_a_manifest_without_a_saved_code_set_are_kept(self):
        self.write('blobs/b-/b-inline.json', dict(content='x'), 40)
        self.write('runs/p/3/1.json', dict(code=dict(digest='c-big', files={'a.py': 'b-inline'}),
                                           environment={}), 2)
        run_records.prune(self.root, 30, now=NOW)
        self.assertTrue(self.exists('blobs/b-/b-inline.json'))

    def test_a_recent_code_set_keeps_its_contents(self):
        """L-237: a code set a run reused (made recent, its manifest not written yet) keeps
        the contents it names, however old they are."""
        self.write('code/c-reused.json', dict(format=run_records.CODE_FORMAT,
                                              files={'a.py': 'b-reused'}), 0)
        self.write('blobs/b-/b-reused.json', dict(content='x'), 40)
        run_records.prune(self.root, 30, now=NOW + DAY)
        self.assertTrue(self.exists('code/c-reused.json'))
        self.assertTrue(self.exists('blobs/b-/b-reused.json'))

    def test_no_prune_while_a_run_saves_its_record(self):
        self.records()
        with run_records._no_prune(self.root):
            self.assertIn('another prune', run_records.prune(self.root, 30, now=NOW)['skipped'])
        self.assertEqual(run_records.prune(self.root, 30, now=NOW)['manifests'], 1)

    def test_a_lock_the_folder_refuses_does_not_hold_a_run(self):
        """On NFS a shared flock of a file not open for reading fails with EBADF: a run must
        not wait out PRUNE_WAIT_SECONDS for it, and the lock file is opened readable."""
        import errno
        import fcntl

        os.makedirs(self.root)
        calls = []

        def refuse(lock, operation):
            calls.append(lock.mode)
            raise OSError(errno.EBADF, 'Bad file descriptor')

        with patch.object(fcntl, 'flock', side_effect=refuse):
            began = time.monotonic()
            with run_records._no_prune(self.root):
                pass
        self.assertLess(time.monotonic() - began, 1)
        self.assertEqual(calls, ['ab+'])

    def test_object_storage_is_left_to_lifecycle_rules(self):
        self.assertIn('lifecycle', run_records.prune('s3://bucket/.run_records', 30)['skipped'])

    def test_the_retention_setting(self):
        for value, days in (('7', 7.0), ('0', None), ('off', None), ('x', 30)):
            with self.subTest(value=value), patch.dict(os.environ,
                                                       {run_records.RETENTION_ENV: value}):
                self.assertEqual(run_records.retention_days(), days)
        with patch.dict(os.environ, {}, clear=True):
            self.assertEqual(run_records.retention_days(), 30)

    def test_recording_prunes_at_most_once_a_day(self):
        class Pipeline:
            pass

        with patch.object(run_records, '_root', return_value=self.root), \
                patch.object(run_records.threading, 'Thread') as thread:
            run_records.prune_now_and_then(Pipeline())
            self.assertEqual(thread.call_count, 1)
            self.write(run_records.PRUNED_FILE, dict(at=time.time()), 0)
            run_records.prune_now_and_then(Pipeline())
            self.assertEqual(thread.call_count, 1, 'pruned again within a day')

    def test_mage_storage_lists_and_cleans_the_records(self):
        self.records()
        with patch('mage_ai.settings.repo.get_variables_dir', return_value=self.folder.name), \
                patch('mage_ai.settings.repo.set_repo_path'), \
                patch.object(run_records.time, 'time', return_value=NOW):
            area = usage.run_records(self.folder.name)
            removable = [i for i in area.items if i.removable]
            self.assertEqual(len(removable), 1)
            self.assertIn('1 manifests past the retention', removable[0].name)
            result = usage.clean([area], only=['run_records'])
        self.assertEqual([r['area'] for r in result['removed']], ['run_records'])
        self.assertFalse(self.exists('runs/p/1'))
        self.assertTrue(self.exists('runs/p/2/1.json'))

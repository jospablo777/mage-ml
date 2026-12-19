"""
Run records: a triggered run records its code, environment and variables, block runs
record their output digests, two runs compare, and a run reproduces after its code
changed.
"""
import textwrap
from pathlib import Path

from mage_ai.data_preparation.models.block import Block
from mage_ai.data_preparation.models.pipeline import Pipeline
from mage_ai.orchestration import run_records
from mage_ai.orchestration.db.models.schedules import PipelineRun
from mage_ai.orchestration.fusion_verify import run_in_process
from mage_ai.orchestration.triggers.api import trigger_pipeline
from mage_ai.tests.base_test import DBTestCase

# The shared file is loaded by path: the test project is named test, which Python's own
# test package shadows where the interpreter ships it (Ubuntu's does).
LOAD = '''
import importlib.util
import os

import pandas as pd

from mage_ai.settings.repo import get_repo_path


def shared():
    path = os.path.join(get_repo_path(), 'run_records_shared.py')
    spec = importlib.util.spec_from_file_location('run_records_shared', path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@data_loader
def load(*args, **kwargs):
    rows = int(kwargs.get('rows', 3))
    factor = shared().FACTOR
    return pd.DataFrame({'id': range(rows), 'value': [i * factor for i in range(rows)]})
'''

TRANSFORM = '''
@transformer
def transform(frame, *args, **kwargs):
    frame['double'] = frame['value'] * {multiplier}
    return frame
'''


class RunRecordsCase(DBTestCase):
    def setUp(self):
        super().setUp()
        self.project = Path(self.repo_path)
        (self.project / 'run_records_shared.py').write_text('FACTOR = 10\n')
        self.addCleanup((self.project / 'run_records_shared.py').unlink)
        self.pipeline = Pipeline.create(self.faker.unique.name(), repo_path=self.repo_path)
        load = Block.create(
            f'{self.pipeline.uuid}_load', 'data_loader', self.repo_path, pipeline=self.pipeline,
        )
        Path(load.file_path).write_text(textwrap.dedent(LOAD))
        transform = Block.create(
            f'{self.pipeline.uuid}_transform', 'transformer', self.repo_path,
            pipeline=self.pipeline, upstream_block_uuids=[load.uuid],
        )
        self.transform_path = Path(transform.file_path)
        self.set_multiplier(2)
        self.load_uuid, self.transform_uuid = load.uuid, transform.uuid
        self.pipeline = Pipeline.get(self.pipeline.uuid, repo_path=self.repo_path)

    def set_multiplier(self, multiplier):
        self.transform_path.write_text(textwrap.dedent(TRANSFORM.format(multiplier=multiplier)))

    def run_pipeline(self, **variables) -> PipelineRun:
        run = trigger_pipeline(self.pipeline.uuid, variables=variables)
        return run_in_process(run, log=lambda _line: None)

    def stored(self, run, block_uuid):
        return self.pipeline.variable_manager.get_variable(
            self.pipeline.uuid, block_uuid, 'output_0', partition=run.execution_partition,
        )


class RunRecordsTest(RunRecordsCase):
    def test_a_run_records_its_code_environment_variables_and_outputs(self):
        run = self.run_pipeline(rows=4)
        self.assertEqual(run.status, PipelineRun.PipelineRunStatus.COMPLETED)

        recorded = run_records.manifest(self.pipeline, run.id)
        files = recorded['code']['files']
        relative = self.transform_path.relative_to(self.project).as_posix()
        self.assertIn(relative, files)
        self.assertIn('run_records_shared.py', files)
        self.assertIn(f'pipelines/{self.pipeline.uuid}/metadata.yaml', files)
        self.assertFalse(recorded['code']['truncated'])
        self.assertEqual(recorded['variables']['names'], ['rows'])
        self.assertEqual(run.metrics[run_records.METRIC]['code'], recorded['code']['digest'])
        environment = run_records.environment_document(
            self.pipeline, recorded['environment']['digest'],
        )
        self.assertIn('pandas', environment['packages'])
        self.assertEqual(environment['python'], recorded['environment']['python'])

        outputs = {b.block_uuid: (b.metrics or {}).get('outputs') for b in run.block_runs}
        self.assertEqual(set(outputs[self.transform_uuid]), {'output_0'})
        self.assertEqual(len(outputs[self.transform_uuid]['output_0']['sha256']), 64)
        self.assertGreater(outputs[self.transform_uuid]['output_0']['bytes'], 0)

    def test_project_catalogs_are_not_code(self):
        before = run_records.code_digest(self.pipeline)
        for name in run_records.SKIPPED_FILES:
            (self.project / name).write_text('datasets: []\n')
            self.addCleanup((self.project / name).unlink)
        self.assertEqual(run_records.code_digest(self.pipeline), before)
        files, _ = run_records.source_files(self.pipeline)
        self.assertFalse(run_records.SKIPPED_FILES & set(files))
        # The same name in a folder of the project is code.
        (self.project / 'run_records_conf').mkdir(exist_ok=True)
        nested = self.project / 'run_records_conf' / 'datasets.yaml'
        nested.write_text('a: 1\n')
        self.addCleanup(lambda: (nested.unlink(), nested.parent.rmdir()))
        self.assertNotEqual(run_records.code_digest(self.pipeline), before)

    def test_files_that_hold_credentials_are_not_kept(self):
        # io_config.yaml and dbt's profiles.yml were stored with each run's code, their
        # passwords in the data folder in clear, a rotated one kept, and shown in a
        # comparison of two runs (Linux campaign, L-170).
        import tempfile

        io_config = self.project / 'io_config.yaml'
        before = io_config.read_text() if io_config.exists() else None
        self.addCleanup(lambda: io_config.write_text(before) if before is not None
                        else io_config.unlink(missing_ok=True))
        io_config.write_text('default:\n  POSTGRES_PASSWORD: CanaryPw1\n')
        dbt = self.project / 'dbt' / 'shop'
        dbt.mkdir(parents=True, exist_ok=True)
        self.addCleanup(lambda: __import__('shutil').rmtree(self.project / 'dbt', True))
        (dbt / 'profiles.yml').write_text('shop:\n  outputs:\n    dev:\n      pass: CanaryPw1\n')

        run = self.run_pipeline(rows=4)
        self.assertEqual(run.status, PipelineRun.PipelineRunStatus.COMPLETED)
        files = run_records.manifest(self.pipeline, run.id)['code']['files']
        self.assertNotIn('io_config.yaml', files)
        self.assertNotIn('dbt/shop/profiles.yml', files)
        records = Path(self.pipeline.variable_manager.pipeline_path(self.pipeline.uuid))
        for folder in records.parents:
            if (folder / '.run_records').is_dir():
                records = folder / '.run_records'
                break
        stored = [p for p in records.rglob('*') if p.is_file()]
        self.assertTrue(stored)
        self.assertFalse([p for p in stored if 'CanaryPw1' in p.read_text(errors='ignore')])

        # A restored copy connects as the project does now.
        io_config.write_text('default:\n  POSTGRES_PASSWORD: Rotated2\n')
        with tempfile.TemporaryDirectory() as workspace:
            destination = Path(workspace) / self.project.name
            run_records.restore_code(self.pipeline, run.id, str(destination))
            self.assertEqual((destination / 'io_config.yaml').read_text(),
                             'default:\n  POSTGRES_PASSWORD: Rotated2\n')
            self.assertTrue((destination / 'dbt' / 'shop' / 'profiles.yml').is_file())

    def test_two_runs_compare_by_code_variables_and_outputs(self):
        first = self.run_pipeline(rows=3)
        self.set_multiplier(3)
        second = self.run_pipeline(rows=3)
        third = self.run_pipeline(rows=5)

        comparison = run_records.compare(self.pipeline, first, second)
        relative = self.transform_path.relative_to(self.project).as_posix()
        self.assertEqual(comparison['code']['changed'], [relative])
        self.assertIn(
            "-    frame['double'] = frame['value'] * 2", comparison['code']['diffs'][relative],
        )
        self.assertTrue(comparison['same_environment'])
        results = {o['block_uuid']: o['result'] for o in comparison['outputs']}
        self.assertEqual(results, {self.load_uuid: 'same', self.transform_uuid: 'differs'})

        later = run_records.compare(self.pipeline, second, third)
        self.assertTrue(later['same_code'])
        self.assertEqual(later['variables']['changed'], ['rows'])
        text = run_records.format_comparison(later)
        self.assertIn('Variables changed: rows', text)
        self.assertIn(f'Output of {self.load_uuid}: differs', text)

    def test_a_run_reproduces_with_its_recorded_code(self):
        original = self.run_pipeline(rows=3)
        self.set_multiplier(7)
        (self.project / 'run_records_shared.py').write_text('FACTOR = 11\n')

        report = run_records.reproduce(self.pipeline, original, log=lambda _line: None)

        self.assertTrue(report['passed'], run_records.format_reproduction(report))
        self.assertTrue(report['code_restored'])
        self.assertEqual(
            {b['block_uuid']: b['result'] for b in report['blocks']},
            {self.load_uuid: 'same', self.transform_uuid: 'same'},
        )
        reproduced = PipelineRun.get(report['reproduced_run_id'])
        self.assertEqual(
            self.stored(reproduced, self.transform_uuid)['double'].tolist(), [0, 20, 40],
        )
        # The project keeps its current code.
        self.assertIn('* 7', self.transform_path.read_text())

    def test_outputs_a_later_run_replaced_are_judged_by_their_digests(self):
        # mage run keeps one copy of each output: after another run, the original's stored
        # values were the newer run's, and a faithful reproduction was reported as different.
        import pandas as pd

        original = self.run_pipeline(rows=3)
        self.pipeline.variable_manager.add_variable(
            self.pipeline.uuid, self.transform_uuid, 'output_0',
            pd.DataFrame({'double': [9, 9, 9]}), partition=original.execution_partition,
        )

        report = run_records.reproduce(self.pipeline, original, log=lambda _line: None)

        results = {b['block_uuid']: b for b in report['blocks']}
        self.assertEqual(results[self.transform_uuid]['result'], 'same',
                         run_records.format_reproduction(report))
        self.assertIn('replaced by a later run', results[self.transform_uuid]['detail'])
        self.assertTrue(report['passed'])

    def test_a_reproduction_prints_no_run_log_records(self):
        """`mage reproduce` printed the reproduced run's log records, JSON lines with cpu and
        memory and each block's progress: 28 of 37 lines in the campaign (L-061)."""
        original = self.run_pipeline(rows=3)
        lines = []
        report = run_records.reproduce(self.pipeline, original, log=lines.append)
        self.assertTrue(report['passed'], run_records.format_reproduction(report))
        self.assertEqual([line for line in lines if line.startswith('INFO:')], [])

    def test_runs_without_a_record_are_explained(self):
        run = self.run_pipeline()
        with self.assertRaises(run_records.RunRecordError) as caught:
            run_records.manifest(self.pipeline, run.id + 1000)
        self.assertIn('has no run record', str(caught.exception))


class RunRecordCostTest(RunRecordsCase):
    """What a run start reads, as a scheduler starting many runs at once pays it (I-610)."""

    def test_a_files_digest_is_kept_until_it_changes(self):
        import hashlib
        import os
        import time
        from unittest.mock import patch

        shared = str(self.project / 'run_records_shared.py')
        # Written a minute ago: a file changed in the last moments is hashed each time.
        old = time.time_ns() - 60_000_000_000
        os.utime(shared, ns=(old, old))
        with patch.object(hashlib, 'file_digest', wraps=hashlib.file_digest) as hashed:
            first = run_records._file_digest(shared)
            self.assertEqual(run_records._file_digest(shared), first)
            self.assertEqual(hashed.call_count, 1)
            Path(shared).write_text('FACTOR = 11\n')
            os.utime(shared, ns=(1, 1))
            changed = run_records._file_digest(shared)
        self.assertNotEqual(changed, first)
        self.assertEqual(hashed.call_count, 2)
        self.assertEqual(changed, hashlib.sha256(b'FACTOR = 11\n').hexdigest())

    def test_each_file_is_stored_once_and_git_read_once_a_moment(self):
        # Code is stored by file: the first record stores each file, an unchanged run
        # stores nothing, and a change to one file stores that file only (SCHEDULER_RUST.md
        # 7b; stored whole, every new set copied every file).
        from unittest.mock import patch

        run_records._git_cache.clear()
        run_records._known_blobs.clear()
        with patch.object(run_records, '_entry', wraps=run_records._entry) as stored, \
                patch.object(run_records, '_git_state', return_value=None) as git:
            first = run_records.prepare(self.pipeline, {})
            # Files with the same content (empty __init__.py files) share one copy.
            files = len(set(first['code']['files'].values()))
            self.assertEqual(stored.call_count, files)
            again = run_records.prepare(self.pipeline, {})
            self.assertEqual(first['code'], again['code'])
            self.assertEqual(stored.call_count, files)
            self.assertEqual(git.call_count, 1)
            self.set_multiplier(3)
            changed = run_records.prepare(self.pipeline, {})
        self.assertNotEqual(changed['code']['digest'], first['code']['digest'])
        self.assertEqual(stored.call_count, files + 1)

    def test_linked_files_are_recorded_where_they_point_inside_the_project_only(self):
        import os
        import tempfile

        outside = Path(tempfile.mkdtemp()) / 'secret.py'
        outside.write_text('KEY = 1\n')
        os.symlink(outside, self.project / 'linked_out.py')
        os.symlink(self.project / 'run_records_shared.py', self.project / 'linked_in.py')
        self.addCleanup((self.project / 'linked_out.py').unlink)
        self.addCleanup((self.project / 'linked_in.py').unlink)

        files, _ = run_records.source_files(self.pipeline)

        self.assertIn('run_records_shared.py', files)
        self.assertNotIn('linked_out.py', files)
        self.assertNotIn('linked_in.py', files)
        self.assertFalse(any('secret' in path for path in files.values()))


class RunRecordStorageTest(RunRecordsCase):
    """Code stored by file (format 2) and records stored whole before it (format 1)."""

    def setUp(self):
        super().setUp()
        run_records._known_blobs.clear()

    def test_a_record_stored_whole_still_reads(self):
        import os

        prepared = run_records.prepare(self.pipeline, {})
        digest = prepared['code']['digest']
        by_file = run_records.code_snapshot(self.pipeline, digest)
        files, _ = run_records.source_files(self.pipeline)
        root = run_records._root(self.pipeline)
        # As 0.7.0 and earlier wrote it: the whole snapshot in the code set's file.
        run_records._storage(self.pipeline).write_json_file(
            os.path.join(root, 'code', f'{digest}.json'), run_records._snapshot(files),
        )
        self.assertEqual(run_records.code_snapshot(self.pipeline, digest), by_file)
        self.assertEqual(sorted(by_file), sorted(files))

    def test_a_missing_file_copy_is_named(self):
        import os

        prepared = run_records.prepare(self.pipeline, {})
        relative, file_digest = sorted(prepared['code']['files'].items())[0]
        root = run_records._root(self.pipeline)
        os.remove(run_records._blob_path(root, file_digest))
        with self.assertRaisesRegex(run_records.RunRecordError, f'missing {relative}'):
            run_records.code_snapshot(self.pipeline, prepared['code']['digest'])

    def test_a_file_changed_while_it_is_stored_is_not_kept_under_its_old_digest(self):
        import os
        from unittest.mock import patch

        files, _ = run_records.source_files(self.pipeline)
        target = files[sorted(files)[0]]
        real_open = open

        def changed_first(path, *args, **kwargs):
            # The file is rewritten between its digest and its copy.
            if path == target:
                with real_open(target, 'a') as file:
                    file.write('\n# changed\n')
            return real_open(path, *args, **kwargs)

        with patch('builtins.open', changed_first):
            prepared = run_records.prepare(self.pipeline, {})
        root = run_records._root(self.pipeline)
        self.assertFalse(os.path.exists(
            os.path.join(root, 'code', f"{prepared['code']['digest']}.json")))
        with self.assertRaises(run_records.RunRecordError):
            run_records.code_snapshot(self.pipeline, prepared['code']['digest'])
        # The next run records the file as it is now.
        again = run_records.prepare(self.pipeline, {})
        self.assertEqual(
            sorted(run_records.code_snapshot(self.pipeline, again['code']['digest'])),
            sorted(files),
        )

    def test_a_code_set_names_its_files_stored_once_each(self):
        import os

        prepared = run_records.prepare(self.pipeline, {})
        root = run_records._root(self.pipeline)
        for file_digest in prepared['code']['files'].values():
            self.assertTrue(os.path.isfile(run_records._blob_path(root, file_digest)))
        stored = run_records._storage(self.pipeline).read_json_file(
            os.path.join(root, 'code', f"{prepared['code']['digest']}.json"))
        self.assertEqual(stored, dict(format=2, files=prepared['code']['files']))

    def test_a_manifest_names_its_saved_code_set_instead_of_listing_it(self):
        import json
        import os

        run = self.run_pipeline()
        directory = run_records._manifest_dir(self.pipeline, run.id)
        stored = json.loads((Path(directory) / '1.json').read_text())
        self.assertEqual(stored['version'], 2)
        self.assertNotIn('files', stored['code'])
        listed = run_records.manifest(self.pipeline, run.id)['code']['files']
        self.assertEqual(stored['code']['file_count'], len(listed))
        self.assertIn('run_records_shared.py', listed)

        # A manifest of 0.7.0 and before lists its files and reads as it is.
        stored['code']['files'] = {'old.py': 'a' * 64}
        stored['version'] = 1
        (Path(directory) / '1.json').write_text(json.dumps(stored))
        self.assertEqual(run_records.manifest(self.pipeline, run.id)['code']['files'],
                         {'old.py': 'a' * 64})

        # Its set deleted: said, not an empty list read as "every file changed".
        del stored['code']['files']
        (Path(directory) / '1.json').write_text(json.dumps(stored))
        os.remove(os.path.join(run_records._root(self.pipeline), 'code',
                               f"{stored['code']['digest']}.json"))
        with self.assertRaisesRegex(run_records.RunRecordError, 'was not kept'):
            run_records.manifest(self.pipeline, run.id)

    def test_a_file_deleted_as_the_run_starts_does_not_fail_its_record(self):
        # CI: "Recording the run record of pipeline run 20 failed: No such file or
        # directory" when a block file went between the listing and its digest.
        import os
        from unittest.mock import patch

        extra = self.project / 'run_records_gone.py'
        extra.write_text('GONE = 1\n')
        real_digest = run_records._file_digest

        def deleted_first(path):
            if path.endswith('run_records_gone.py') and os.path.exists(path):
                os.remove(path)
            return real_digest(path)

        with patch.object(run_records, '_file_digest', deleted_first):
            prepared = run_records.prepare(self.pipeline, {})
        self.assertNotIn('run_records_gone.py', prepared['code']['files'])
        self.assertIn('run_records_shared.py', prepared['code']['files'])
        self.assertEqual(
            sorted(run_records.code_snapshot(self.pipeline, prepared['code']['digest'])),
            sorted(prepared['code']['files']),
        )

    def test_a_file_deleted_before_its_copy_leaves_the_set_unsaved(self):
        import os
        from unittest.mock import patch

        extra = self.project / 'run_records_late.py'
        extra.write_text('LATE = 1\n')
        self.addCleanup(lambda: extra.exists() and extra.unlink())
        real_open = open
        opens = []

        def deleted_at_copy(path, *args, **kwargs):
            # The first read is its digest, the second its copy.
            if str(path).endswith('run_records_late.py') and 'rb' in args:
                opens.append(path)
                if len(opens) == 2:
                    os.remove(path)
            return real_open(path, *args, **kwargs)

        with patch('builtins.open', deleted_at_copy):
            prepared = run_records.prepare(self.pipeline, {})
        self.assertIn('run_records_late.py', prepared['code']['files'])
        self.assertEqual(len(opens), 2)
        self.assertFalse(os.path.exists(os.path.join(
            run_records._root(self.pipeline), 'code', f"{prepared['code']['digest']}.json")))


class OldCredentialCopiesTest(RunRecordsCase):
    """
    Records made before 0.9.3 kept io_config.yaml, profiles.yml and secrets.toml with each
    code set, their passwords in clear under .run_records (L-170). They are removed; a
    restore writes the project's own, as it already did.
    """

    def setUp(self):
        import os

        super().setUp()
        run_records._known_blobs.clear()
        run_records._credential_cleanups.clear()
        self.io_config = self.project / 'io_config.yaml'
        before = self.io_config.read_text() if self.io_config.exists() else None
        self.addCleanup(lambda: self.io_config.write_text(before) if before is not None
                        else self.io_config.unlink(missing_ok=True))
        self.canary = 'CanaryPw1'
        self.io_config.write_text(f'default:\n  POSTGRES_PASSWORD: {self.canary}\n')
        self.root = Path(run_records._root(self.pipeline))
        marker = self.root / run_records.CREDENTIALS_REMOVED
        self.addCleanup(lambda: marker.unlink(missing_ok=True))
        if marker.exists():
            os.remove(marker)

    def old_record(self, whole: bool = False, extra: dict = None) -> PipelineRun:
        """A run whose code set holds io_config.yaml, as 0.9.2 wrote it."""
        import hashlib

        run = self.run_pipeline()
        digest = run_records.manifest(self.pipeline, run.id)['code']['digest']
        files, _ = run_records.source_files(self.pipeline)
        files = dict(files, **{'io_config.yaml': str(self.io_config)}, **(extra or {}))
        set_path = self.root / 'code' / f'{digest}.json'
        set_path.unlink()
        run_records._known_blobs.clear()
        if whole:
            run_records._storage(self.pipeline).write_json_file(
                str(set_path), run_records._snapshot(files),
            )
        else:
            code = {
                relative: hashlib.sha256(Path(path).read_bytes()).hexdigest()
                for relative, path in files.items()
            }
            run_records._save_code(self.pipeline, str(self.root), digest, code, files)
        self.assertTrue(self.canaries(), 'the old record holds the password')
        return run

    def canaries(self):
        return [
            p for p in self.root.rglob('*')
            if p.is_file() and self.canary in p.read_text(errors='ignore')
        ]

    def restored_io_config(self, run) -> str:
        import tempfile

        self.io_config.write_text('default:\n  POSTGRES_PASSWORD: Rotated2\n')
        with tempfile.TemporaryDirectory() as workspace:
            destination = Path(workspace) / self.project.name
            run_records.restore_code(self.pipeline, run.id, str(destination))
            self.assertEqual(
                (destination / self.transform_path.relative_to(self.project)).read_text(),
                self.transform_path.read_text(),
            )
            return (destination / 'io_config.yaml').read_text()

    def test_copies_kept_by_file_are_removed(self):
        run = self.old_record()

        run_records.remove_kept_credentials(self.pipeline)

        self.assertEqual(self.canaries(), [])
        self.assertIn('Rotated2', self.restored_io_config(run))

    def test_copies_in_a_record_stored_whole_are_removed(self):
        run = self.old_record(whole=True)

        run_records.remove_kept_credentials(self.pipeline)

        self.assertEqual(self.canaries(), [])
        self.assertIn('Rotated2', self.restored_io_config(run))

    def test_a_copy_another_file_shares_stays(self):
        # A password of its own: the twin's copy stays, and the project folder is the
        # other tests' too.
        self.canary = 'TwinPw3'
        self.io_config.write_text(f'default:\n  POSTGRES_PASSWORD: {self.canary}\n')
        twin = self.project / 'io_config_example.yaml'
        self.addCleanup(lambda: twin.unlink(missing_ok=True))
        twin.write_text(self.io_config.read_text())
        run = self.old_record(extra={'io_config_example.yaml': str(twin)})

        run_records.remove_kept_credentials(self.pipeline)

        self.restored_io_config(run)

    def test_the_next_recorded_run_removes_them(self):
        self.old_record()
        # As after an upgrade: the records folder was not cleaned yet.
        for thread in list(run_records._credential_cleanups.values()):
            thread.join(timeout=60)
        run_records._credential_cleanups.clear()
        (self.root / run_records.CREDENTIALS_REMOVED).unlink(missing_ok=True)
        self.assertTrue(self.canaries())

        self.run_pipeline()
        for thread in list(run_records._credential_cleanups.values()):
            thread.join(timeout=60)

        self.assertEqual(self.canaries(), [])
        self.assertTrue((self.root / run_records.CREDENTIALS_REMOVED).is_file())


class PruneBesideARunTest(RunRecordsCase):
    """
    L-237: a run on code that had not changed for longer than the retention reused the code
    set, its contents and the environment saved more than 30 days before. A prune (another
    run's, once a day) between that run's preparation and its manifest found them old and
    referred to by no manifest, and removed them: the run's record then named a code set
    and an environment that were gone.
    """

    def test_a_run_on_code_older_than_the_retention_keeps_its_code_and_environment(self):
        import os
        import shutil
        import time

        first = self.run_pipeline(rows=1)
        recorded = run_records.manifest(self.pipeline, first.id)
        root = run_records._root(self.pipeline)
        # As 40 days later, after an earlier prune removed the first run's manifest.
        shutil.rmtree(os.path.join(root, 'runs', self.pipeline.uuid))
        old = time.time() - 40 * run_records.DAY_SECONDS
        paths = [os.path.join(root, 'code', f"{recorded['code']['digest']}.json"),
                 os.path.join(root, 'environments',
                              f"{recorded['environment']['digest']}.json")]
        paths += [run_records._blob_path(root, digest)
                  for digest in recorded['code']['files'].values()]
        for path in paths:
            os.utime(path, (old, old))

        prepared = run_records.prepare(self.pipeline, {})
        run_records.prune(root, 30)
        run = PipelineRun.create(pipeline_uuid=self.pipeline.uuid,
                                 pipeline_schedule_id=first.pipeline_schedule_id)
        run_records.write_manifest(self.pipeline, run, prepared)

        again = run_records.manifest(self.pipeline, run.id)
        self.assertEqual(again['code']['digest'], recorded['code']['digest'])
        snapshot = run_records.code_snapshot(self.pipeline, again['code']['digest'])
        self.assertEqual(set(snapshot), set(recorded['code']['files']))
        environment = run_records.environment_document(
            self.pipeline, again['environment']['digest'])
        self.assertIn('pandas', environment['packages'])

    def test_a_set_and_a_blob_removed_after_the_preparation_are_saved_again(self):
        import os
        from unittest import mock

        first = self.run_pipeline(rows=1)
        recorded = run_records.manifest(self.pipeline, first.id)
        root = run_records._root(self.pipeline)
        prepared = run_records.prepare(self.pipeline, {})
        # As a prune that ended between the preparation and the manifest, and removed them.
        set_path = os.path.join(root, 'code', f"{recorded['code']['digest']}.json")
        blob = run_records._blob_path(root, recorded['code']['files']['run_records_shared.py'])
        env_path = os.path.join(root, 'environments',
                                f"{recorded['environment']['digest']}.json")
        for path in (set_path, blob, env_path):
            os.remove(path)
        with open(os.path.join(root, run_records.GENERATION_FILE), 'w') as file:
            file.write('a later prune')
        run = PipelineRun.create(pipeline_uuid=self.pipeline.uuid,
                                 pipeline_schedule_id=first.pipeline_schedule_id)
        with mock.patch.object(run_records, 'prune_now_and_then'):
            run_records.write_manifest(self.pipeline, run, prepared)

        for path in (set_path, blob, env_path):
            self.assertTrue(os.path.exists(path), path)
        snapshot = run_records.code_snapshot(self.pipeline, recorded['code']['digest'])
        self.assertEqual(snapshot['run_records_shared.py']['content'], 'FACTOR = 10\n')

    def test_a_folder_that_refuses_the_refresh_records_the_run(self):
        from unittest import mock

        self.run_pipeline(rows=1)
        with mock.patch.object(run_records.os, 'utime', side_effect=PermissionError('ro')):
            run = self.run_pipeline(rows=1)
        self.assertEqual(run.status, PipelineRun.PipelineRunStatus.COMPLETED)
        self.assertIn('code', run_records.manifest(self.pipeline, run.id))

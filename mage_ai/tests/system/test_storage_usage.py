"""
`mage storage`: what MageML keeps on a machine and what can go. Old block builds, incremental
data and environments whose worker definition is gone can go; shared dependencies only when
asked; nothing a running build, run or environment preparation holds.
"""
import fcntl
import json
import os
import shutil
import tempfile
import time
from pathlib import Path

from mage_ai.system.storage import usage
from mage_ai.tests.base_test import TestCase

DAY = 86400


def touch(path: Path, days_old: float = 0, size: int = 10) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(b'x' * size)
    moment = time.time() - days_old * DAY
    os.utime(path, (moment, moment))
    return path


class StorageUsageTest(TestCase):
    def setUp(self):
        super().setUp()
        self.root = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.root, True)
        self.now = time.time()

    def by_name(self, area):
        return {item.name: item for item in area.items}

    def test_old_block_builds_and_incremental_data_can_go_dependencies_only_when_asked(self):
        target = self.root / 'target'
        release = target / 'release'
        touch(release / 'block_old_1a2b', days_old=30)
        touch(release / 'block_old_1a2b.d', days_old=30)
        touch(release / 'deps' / 'block_old_1a2b-0f9e', days_old=30)
        touch(release / '.fingerprint' / 'block_old_1a2b-0f9e' / 'bin', days_old=30)
        touch(release / 'block_new_3c4d', days_old=1)
        touch(release / 'deps' / 'libpolars-77aa.rlib', days_old=60, size=1000)
        touch(release / 'incremental' / 'block_new-1' / 'x', days_old=1)
        items = self.by_name(usage.rust_builds(target, 14, False, time.time()))
        old = items['release/block_old_1a2b']
        self.assertTrue(old.removable)
        self.assertEqual(len(old.paths), 4)
        self.assertIn('unused for 30 days', old.reason)
        self.assertFalse(items['release/block_new_3c4d'].removable)
        self.assertTrue(items['release/incremental'].removable)
        self.assertFalse(items['release/dependencies'].removable)
        # --all: everything of the profile.
        items = self.by_name(usage.rust_builds(target, 14, True, self.now))
        self.assertTrue(all(i.removable for i in items.values()))

    def test_nothing_goes_while_a_build_holds_the_profile(self):
        target = self.root / 'target'
        touch(target / 'release' / 'block_old_1a2b', days_old=30)
        lock = open(touch(target / 'release' / '.cargo-lock', size=0), 'a')
        self.addCleanup(lock.close)
        fcntl.flock(lock, fcntl.LOCK_EX)
        area = usage.rust_builds(target, 14, True, self.now)
        self.assertTrue(area.items)
        self.assertFalse(any(i.removable for i in area.items))
        self.assertEqual({i.reason for i in area.items}, {'a build is running'})

    def test_an_environment_whose_definition_is_gone_can_go(self):
        envs = self.root / 'environments'
        kept_source = self.root / 'workers' / 'tools'
        kept_source.mkdir(parents=True)
        for name, source in (('a' * 24, kept_source), ('b' * 24, self.root / 'gone')):
            touch(envs / name / 'lib' / 'x.py')
            (envs / name / 'mage-environment.json').write_text(json.dumps(
                dict(worker=f'w_{name[0]}', source=str(source))))
        touch(envs / ('c' * 24) / 'half', days_old=3)
        items = self.by_name(usage.environments(envs, self.now))
        self.assertFalse(items['w_a'].removable)
        self.assertEqual(items['w_a'].reason, 'in use')
        self.assertTrue(items['w_b'].removable)
        self.assertIn('is gone', items['w_b'].reason)
        self.assertTrue(items['c' * 24].removable)

    def test_a_run_folder_a_run_holds_stays(self):
        project = self.root / 'project'
        slot = project / '.mage' / 'triggers' / 'orders' / '0'
        touch(slot / 'box' / 'service.json', days_old=30)
        old_free = project / '.mage' / 'triggers' / 'orders' / '1'
        touch(old_free / 'box' / 'service.json', days_old=30)
        lock = open(touch(slot / 'lock', days_old=30, size=0), 'a')
        self.addCleanup(lock.close)
        fcntl.flock(lock, fcntl.LOCK_EX)
        areas = {a.key: a for a in usage.project_folders(project, 14, self.now)}
        items = self.by_name(areas['project_triggers'])
        self.assertEqual(items['orders/0'].reason, 'in use')
        self.assertFalse(items['orders/0'].removable)
        self.assertTrue(items['orders/1'].removable)

    def test_a_run_that_starts_after_the_look_keeps_its_folder(self):
        """The look and the removal are apart: a run that took its slot's lock between them
        lost its folder (I-864). Clean takes the lock first, and keeps what is held."""
        project = self.root / 'project'
        slot = project / '.mage' / 'triggers' / 'orders' / '0'
        touch(slot / 'box' / 'service.json', days_old=30)
        touch(slot / 'lock', days_old=30, size=0)
        areas = usage.project_folders(project, 14, self.now)
        triggers = next(a for a in areas if a.key == 'project_triggers')
        self.assertTrue(self.by_name(triggers)['orders/0'].removable)
        # A run starts now.
        lock = open(slot / 'lock', 'a')
        self.addCleanup(lock.close)
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        report = usage.clean(areas)
        self.assertTrue((slot / 'box' / 'service.json').exists())
        self.assertEqual(report['removed'], [])
        self.assertIn('orders/0: in use now, kept', report['errors'])
        # Once it ends, the folder can go, and clean held the lock while removing it.
        fcntl.flock(lock, fcntl.LOCK_UN)
        report = usage.clean(areas)
        self.assertFalse(slot.exists())
        self.assertEqual([r['name'] for r in report['removed']], ['orders/0'])

    def test_the_api_answer_leaves_the_locks_out(self):
        target = self.root / 'target'
        touch(target / 'release' / 'block_old_1a2b', days_old=30)
        answer = usage.rust_builds(target, 14, False, self.now).to_dict()
        self.assertNotIn('locks', answer['items'][0])

    def test_clean_removes_what_can_go_and_a_dry_run_nothing(self):
        target = self.root / 'target'
        old = touch(target / 'release' / 'block_old_1a2b', days_old=30, size=4096)
        new = touch(target / 'release' / 'block_new_3c4d', days_old=1)
        areas = [usage.rust_builds(target, 14, False, self.now)]
        report = usage.clean(areas, dry_run=True)
        self.assertTrue(old.exists())
        self.assertEqual([r['name'] for r in report['removed']], ['release/block_old_1a2b'])
        report = usage.clean(areas)
        self.assertFalse(old.exists())
        self.assertTrue(new.exists())
        self.assertGreaterEqual(report['bytes_freed'], 4096)
        self.assertEqual(report['errors'], [])


    def test_a_folder_over_its_cap_loses_its_oldest_block_builds_first(self):
        target = self.root / 'target'
        oldest = touch(target / 'release' / 'block_a_1', days_old=40, size=1 << 20)
        older = touch(target / 'release' / 'block_b_2', days_old=20, size=1 << 20)
        today = touch(target / 'release' / 'block_c_3', days_old=2, size=1 << 20)
        shared = touch(target / 'release' / 'deps' / 'libpolars-1.rlib', days_old=90,
                       size=1 << 20)
        # 4 MB in all, a 2.5 MB cap: the two oldest blocks would do, the oldest first.
        report = usage.trim_rust_builds(target, int(2.5 * (1 << 20)))
        self.assertFalse(oldest.exists())
        self.assertFalse(older.exists())
        self.assertTrue(today.exists(), 'built within a week: kept')
        self.assertTrue(shared.exists(), 'shared dependencies stay')
        self.assertEqual([r['name'] for r in report['removed']],
                         ['release/block_a_1', 'release/block_b_2'])
        # Under the cap: nothing goes.
        self.assertEqual(usage.trim_rust_builds(target, 1 << 30)['removed'], [])
        # Dependencies alone over the cap: blocks are not removed for nothing.
        again = touch(target / 'release' / 'block_d_4', days_old=40, size=1 << 20)
        self.assertEqual(usage.trim_rust_builds(target, 1 << 19)['removed'], [])
        self.assertTrue(again.exists())

    def test_the_cap_is_looked_at_once_in_a_while(self):
        target = self.root / 'target'
        target.mkdir()
        with self.subTest('no cap'):
            os.environ['MAGE_RUST_TARGET_MAX_GB'] = '0'
            self.addCleanup(os.environ.pop, 'MAGE_RUST_TARGET_MAX_GB', None)
            usage.trim_after_build(target)
            self.assertFalse((target / usage.TRIM_MARKER).exists())
        os.environ['MAGE_RUST_TARGET_MAX_GB'] = '30'
        usage.trim_after_build(target)
        marker = target / usage.TRIM_MARKER
        first = marker.stat().st_mtime
        os.utime(marker, (first - 60, first - 60))
        usage.trim_after_build(target)
        self.assertEqual(marker.stat().st_mtime, first - 60, 'not again within 6 hours')


class StorageCommandTest(TestCase):
    def test_show_and_clean_from_the_command_line(self):
        from typer.testing import CliRunner

        from mage_ai.cli.main import app

        root = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, root, True)
        target = root / 'rust' / 'target'
        old = touch(target / 'release' / 'block_old_1a2b', days_old=30, size=8192)
        envs = root / 'environments'
        touch(envs / ('b' * 24) / 'lib' / 'x.py')
        (envs / ('b' * 24) / 'mage-environment.json').write_text(
            json.dumps(dict(worker='gone', source=str(root / 'nowhere'))))
        env = dict(MAGE_RUST_TARGET_DIR=str(target), MAGE_ENVIRONMENTS_DIR=str(envs))
        runner = CliRunner()
        shown = runner.invoke(app, ['storage', 'show', '--items'], env=env)
        self.assertEqual(shown.exit_code, 0, shown.output)
        self.assertIn('Rust block builds', shown.output)
        self.assertIn('[x]', shown.output)
        self.assertIn('mage storage clean', shown.output)
        as_json = json.loads(runner.invoke(app, ['storage', 'show', '--json'], env=env).output)
        self.assertEqual({a['key'] for a in as_json},
                         {'rust_builds', 'rust_programs', 'environments'})
        wrong = runner.invoke(app, ['storage', 'clean', '--area', 'nope'], env=env)
        self.assertEqual(wrong.exit_code, 2)
        cleaned = runner.invoke(app, ['storage', 'clean'], env=env)
        self.assertEqual(cleaned.exit_code, 0, cleaned.output)
        self.assertIn('Freed', cleaned.output)
        self.assertFalse(old.exists())
        self.assertFalse((envs / ('b' * 24)).exists())


class FreeDiskSpaceTutorialTest(TestCase):
    """docs/guides/developer-ux/free-disk-space.mdx as written, on caches made for the test."""

    def test_the_tutorial_runs_as_written(self):
        import re
        import shlex

        from typer.testing import CliRunner

        from mage_ai.cli.main import app

        page = (Path(__file__).resolve().parents[3] / 'docs' / 'guides' / 'developer-ux'
                / 'free-disk-space.mdx').read_text()
        steps = dict(re.findall(r'```bash (\w+)\n(.*?)\n```', page, re.DOTALL))
        self.assertEqual(list(steps), ['measure', 'items', 'dry_run', 'clean', 'after'])
        root = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, root, True)
        old = touch(root / 'rust' / 'target' / 'release' / 'block_old_1a2b', days_old=30,
                    size=1 << 20)
        envs = root / 'environments'
        touch(envs / ('b' * 24) / 'lib' / 'x.py', size=1 << 20)
        (envs / ('b' * 24) / 'mage-environment.json').write_text(
            json.dumps(dict(worker='old_tools', source=str(root / 'deleted_project'))))
        env = dict(MAGE_RUST_TARGET_DIR=str(root / 'rust' / 'target'),
                   MAGE_ENVIRONMENTS_DIR=str(envs))
        runner = CliRunner()
        out = {}
        for name, command in steps.items():
            args = shlex.split(command)
            self.assertEqual(args[:2], ['mage', 'storage'], command)
            result = runner.invoke(app, args[1:], env=env)
            self.assertEqual(result.exit_code, 0, f'{command}\n{result.output}')
            out[name] = result.output
        self.assertIn('2.0 MB can go', out['measure'])
        self.assertIn('[x]', out['items'])
        self.assertIn('old_tools', out['items'])
        self.assertIn('is gone', out['items'])
        self.assertIn('Would free', out['dry_run'])
        self.assertIn('Freed', out['clean'])
        self.assertFalse(old.exists())
        self.assertIn('0 B can go', out['after'])


class MissingProjectStorageTest(TestCase):
    def test_a_project_that_does_not_exist_is_refused(self):
        # It showed the machine's areas and offered `mage storage clean --project` for it.
        from typer.testing import CliRunner

        from mage_ai.cli.main import app

        for command in ('show', 'clean'):
            with self.subTest(command=command):
                result = CliRunner().invoke(
                    app, ['storage', command, '--project', '/no/such/project'],
                )
                self.assertEqual(result.exit_code, 2, result.output)
                self.assertIn('/no/such/project does not exist', result.output)

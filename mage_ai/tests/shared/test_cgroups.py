import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from mage_ai.shared import cgroups

GiB = 2**30


class CgroupsTest(unittest.TestCase):
    """A systemd service sees the machine's files at /sys/fs/cgroup's root; its own limit is
    in the group /proc/self/cgroup names, or in one of that group's parents."""

    def tree(self, own: str, files: dict):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        root = Path(folder.name) / 'cgroup'
        for path, text in files.items():
            (root / path).parent.mkdir(parents=True, exist_ok=True)
            (root / path).write_text(text)
        (root / own.strip('/')).mkdir(parents=True, exist_ok=True)
        proc = Path(folder.name) / 'proc_cgroup'
        proc.write_text(f'0::{own}\n')
        for patcher in (patch.object(cgroups, 'CGROUP_ROOT', root),
                        patch.object(cgroups, 'PROC_CGROUP', proc)):
            patcher.start()
            self.addCleanup(patcher.stop)

    def test_the_lowest_limit_on_the_way_up_counts(self):
        self.tree('/user.slice/app.slice/mage.scope', {
            'user.slice/memory.max': str(8 * GiB),
            'user.slice/app.slice/memory.max': 'max',
            'user.slice/app.slice/mage.scope/memory.max': str(3 * GiB),
            'user.slice/app.slice/mage.scope/memory.current': str(GiB),
            'user.slice/app.slice/mage.scope/memory.events': 'low 0\nhigh 0\noom 2\noom_kill 1\n',
        })
        self.assertEqual(cgroups.memory_limit(), 3 * GiB)
        self.assertEqual(cgroups.memory_used(), GiB)
        self.assertEqual(cgroups.oom_kills(), 1)

    def test_a_parents_lower_limit_counts(self):
        self.tree('/system.slice/mage.service', {
            'system.slice/memory.max': str(2 * GiB),
            'system.slice/mage.service/memory.max': 'max',
        })
        self.assertEqual(cgroups.memory_limit(), 2 * GiB)

    def test_no_limit_anywhere_is_none(self):
        self.tree('/user.slice', {'user.slice/memory.max': 'max'})
        self.assertIsNone(cgroups.memory_limit())

    def test_cgroup_v1_reads_the_memory_controller(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        root = Path(folder.name) / 'cgroup'
        (root / 'memory' / 'docker' / 'abc').mkdir(parents=True)
        (root / 'memory' / 'docker' / 'abc' / 'memory.limit_in_bytes').write_text(str(GiB))
        proc = Path(folder.name) / 'proc_cgroup'
        proc.write_text('12:cpu,cpuacct:/docker/abc\n9:memory:/docker/abc\n')
        with patch.object(cgroups, 'CGROUP_ROOT', root), \
                patch.object(cgroups, 'PROC_CGROUP', proc):
            self.assertEqual(cgroups.memory_limit(), GiB)

    def test_admission_counts_the_groups_limit(self):
        # In a container limited to 4 GiB on a 64 GiB host, blocks were admitted against 51 GiB.
        from mage_ai.orchestration import resources

        with patch('psutil.virtual_memory') as memory, \
                patch.object(cgroups, 'memory_limit', return_value=4 * GiB):
            memory.return_value.total = 64 * GiB
            self.assertEqual(resources._host_memory(), int(4 * GiB * 0.8))
        with patch('psutil.virtual_memory') as memory, \
                patch.object(cgroups, 'memory_limit', return_value=None):
            memory.return_value.total = 64 * GiB
            self.assertEqual(resources._host_memory(), int(64 * GiB * 0.8))

    def test_a_block_killed_for_memory_says_so(self):
        from mage_ai.orchestration import pipeline_scheduler_original as scheduler

        with patch.object(cgroups, 'oom_kills', return_value=3), \
                patch.object(cgroups, 'memory_limit', return_value=3 * GiB):
            message = scheduler._crash_cause(dict(oom_kills=2))
        self.assertIn('using more memory than it could have (the limit here is 3.0 GiB)',
                      message)
        with patch.object(cgroups, 'oom_kills', return_value=2):
            self.assertIn('may run out of memory', scheduler._crash_cause(dict(oom_kills=2)))

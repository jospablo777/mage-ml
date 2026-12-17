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

    def test_a_block_that_died_on_a_full_disk_says_so(self):
        # Two soak runs failed "may run out of memory" while /dev/shm, which held the
        # project's data, was full: their processes could not start (L-216).
        from mage_ai.orchestration import pipeline_scheduler_original as scheduler

        with patch.object(cgroups, 'oom_kills', return_value=2):
            message = scheduler._crash_cause(dict(oom_kills=2, disk_full='/data/mage'))
        self.assertIn('the disk that holds /data/mage was full', message)
        self.assertNotIn('memory', message)

    def test_a_crash_records_a_full_disk(self):
        from collections import namedtuple

        from mage_ai.orchestration import pipeline_scheduler_original as scheduler

        usage = namedtuple('usage', 'total used free')
        with patch('shutil.disk_usage', return_value=usage(100 * GiB, 100 * GiB, 10 * 2**20)):
            self.assertEqual(scheduler._full_disk('/data/mage'), '/data/mage')
        with patch('shutil.disk_usage', return_value=usage(100 * GiB, 50 * GiB, 50 * GiB)):
            self.assertIsNone(scheduler._full_disk('/data/mage'))
        with patch('shutil.disk_usage', side_effect=OSError('gone')):
            self.assertIsNone(scheduler._full_disk('/data/mage'))


class CpuLimitTest(CgroupsTest):
    """A CPU quota (docker --cpus, a Kubernetes CPU limit, systemd's CPUQuota) leaves the
    affinity at every CPU of the host: a project's resources counted 32 CPUs in a group
    allowed 2 (Linux campaign, L-069)."""

    def test_the_lowest_quota_on_the_way_up_counts(self):
        self.tree('/kubepods.slice/pod.slice/cri.scope', {
            'kubepods.slice/cpu.max': 'max 100000',
            'kubepods.slice/pod.slice/cpu.max': '250000 100000',
            'kubepods.slice/pod.slice/cri.scope/cpu.max': 'max 100000',
        })
        self.assertEqual(cgroups.cpu_limit(), 2.5)

    def test_no_quota_is_none(self):
        self.tree('/user.slice', {'user.slice/cpu.max': 'max 100000'})
        self.assertIsNone(cgroups.cpu_limit())

    def test_cgroup_v1_reads_the_cfs_quota(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        root = Path(folder.name) / 'cgroup'
        (root / 'cpu' / 'docker' / 'abc').mkdir(parents=True)
        (root / 'cpu' / 'docker' / 'abc' / 'cpu.cfs_quota_us').write_text('150000')
        (root / 'cpu' / 'docker' / 'abc' / 'cpu.cfs_period_us').write_text('100000')
        proc = Path(folder.name) / 'proc_cgroup'
        proc.write_text('12:cpu,cpuacct:/docker/abc\n9:memory:/docker/abc\n')
        with patch.object(cgroups, 'CGROUP_ROOT', root), patch.object(cgroups, 'PROC_CGROUP', proc):
            self.assertEqual(cgroups.cpu_limit(), 1.5)

    def test_the_project_counts_the_cpus_it_may_use(self):
        from mage_ai.orchestration import resources

        self.tree('/user.slice/mage.scope', {'user.slice/mage.scope/cpu.max': '200000 100000'})
        with patch('os.sched_getaffinity', return_value=set(range(32)), create=True):
            self.assertEqual(resources._host_cpus(), 2)
        self.tree('/user.slice/mage.scope', {'user.slice/mage.scope/cpu.max': '50000 100000'})
        with patch('os.sched_getaffinity', return_value=set(range(32)), create=True):
            self.assertEqual(resources._host_cpus(), 1)
        self.tree('/user.slice/mage.scope', {'user.slice/mage.scope/cpu.max': 'max 100000'})
        with patch('os.sched_getaffinity', return_value={0, 1, 2, 3}, create=True):
            self.assertEqual(resources._host_cpus(), 4)

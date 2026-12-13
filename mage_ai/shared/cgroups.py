"""
The memory limit, use and out-of-memory kills of this process's control group on Linux. A
systemd service or scope sees the whole machine at /sys/fs/cgroup; its own group is the
path /proc/self/cgroup names. In a container that path is the namespace's root.
"""
from pathlib import Path
from typing import Optional

CGROUP_ROOT = Path('/sys/fs/cgroup')
PROC_CGROUP = Path('/proc/self/cgroup')
# cgroup v1 writes this or more for "no limit".
NO_LIMIT = 9223372036854771712


def _read(path: Path) -> Optional[str]:
    try:
        return path.read_text(encoding='utf-8').strip()
    except OSError:
        return None


def _own(controller: str) -> Optional[Path]:
    """This process's group: the unified hierarchy (v2), or a v1 controller's."""
    text = _read(PROC_CGROUP)
    if not text:
        return None
    for line in text.splitlines():
        hierarchy, _, rest = line.partition(':')
        controllers, _, path = rest.partition(':')
        if (hierarchy == '0' and not controllers and controller == '') or (
            controller and controller in controllers.split(',')
        ):
            base = CGROUP_ROOT / controller if controller else CGROUP_ROOT
            directory = base / path.lstrip('/')
            return directory if directory.is_dir() else None
    return None


def _limits(directory: Path, name: str, root: Path):
    while True:
        value = _read(directory / name)
        if value and value != 'max' and value.isdigit() and int(value) < NO_LIMIT:
            yield int(value)
        if directory == root or root not in directory.parents:
            return
        directory = directory.parent


def memory_limit() -> Optional[int]:
    """The lowest memory limit from this process's group up to the root, in bytes."""
    unified = _own('')
    if unified is not None:
        return min(_limits(unified, 'memory.max', CGROUP_ROOT), default=None)
    v1 = _own('memory')
    if v1 is not None:
        return min(_limits(v1, 'memory.limit_in_bytes', CGROUP_ROOT / 'memory'), default=None)
    return None


def memory_used() -> Optional[int]:
    unified = _own('')
    value = _read(unified / 'memory.current') if unified is not None else None
    if value is None:
        v1 = _own('memory')
        value = _read(v1 / 'memory.usage_in_bytes') if v1 is not None else None
    return int(value) if value and value.isdigit() else None


def oom_kills() -> Optional[int]:
    """Processes of this group (and its children) the out-of-memory killer has stopped."""
    unified = _own('')
    text = _read(unified / 'memory.events') if unified is not None else None
    for line in (text or '').splitlines():
        key, _, count = line.partition(' ')
        if key == 'oom_kill' and count.isdigit():
            return int(count)
    return None


def cpu_limit() -> Optional[float]:
    """The lowest CPU quota from this process's group up to the root, in CPUs (2.5 for
    "250000 100000"); None without one. A quota (docker --cpus, a Kubernetes CPU limit,
    systemd's CPUQuota) leaves the process's CPU affinity at every CPU of the host."""
    unified = _own('')
    if unified is not None:
        found = []
        directory = unified
        while True:
            quota, _, period = (_read(directory / 'cpu.max') or '').partition(' ')
            if quota.isdigit() and period.isdigit() and int(period) > 0:
                found.append(int(quota) / int(period))
            if directory == CGROUP_ROOT or CGROUP_ROOT not in directory.parents:
                break
            directory = directory.parent
        return min(found, default=None)
    v1 = _own('cpu')
    if v1 is not None:
        quota, period = _read(v1 / 'cpu.cfs_quota_us'), _read(v1 / 'cpu.cfs_period_us')
        if quota and quota.isdigit() and period and period.isdigit() and int(period) > 0:
            return int(quota) / int(period)
    return None

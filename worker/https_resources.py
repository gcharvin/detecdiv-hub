"""CPU and RAM visible to an HTTPS worker and limits applied by its runtime."""

from pathlib import Path

import psutil

from worker.cpu_usage import get_cpu_topology


CGROUP = Path("/sys/fs/cgroup")
MIB = 1024**2


def cgroup_value(name):
    try:
        return (CGROUP / name).read_text(encoding="ascii").strip()
    except OSError:
        return ""


def memory_limit_mib():
    value = cgroup_value("memory.max") or cgroup_value("memory/memory.limit_in_bytes")
    if value.isdecimal() and 0 < int(value) < 2**60:
        return max(1, int(value) // MIB)
    return None


def cpu_quota_cores():
    quota = cgroup_value("cpu.max").split()
    if not quota:
        quota = [cgroup_value("cpu/cpu.cfs_quota_us"), cgroup_value("cpu/cpu.cfs_period_us")]
    if len(quota) == 2 and all(value.isdecimal() and int(value) > 0 for value in quota):
        return int(quota[0]) / int(quota[1])
    return None


def worker_resources():
    host_cpus, affinity_cpus = get_cpu_topology()
    caps = [value for value in (affinity_cpus, cpu_quota_cores()) if value is not None]
    return {
        "host_cpu_count": host_cpus,
        "available_cpu_count": affinity_cpus,
        "cpu_limit_cores": min(caps) if caps else None,
        "host_ram_mib": psutil.virtual_memory().total // MIB,
        "memory_limit_mib": memory_limit_mib(),
    }

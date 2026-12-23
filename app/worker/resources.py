"""Collect bounded worker observations outside the transport event loop."""

import os
import platform
import shutil
import subprocess
import sys
from pathlib import Path
from time import monotonic, sleep

import psutil
from loguru import logger

from app.domain.scheduling.resources import GPU, ResourceSnapshot

CGROUP = Path("/sys/fs/cgroup")


def _usage_usec() -> int:
    for line in (CGROUP / "cpu.stat").read_text().splitlines():
        if line.startswith("usage_usec "):
            return int(line.split()[1])
    raise ValueError("missing cgroup CPU usage")


def _cpu(cores: float) -> tuple[float, float | None]:
    try:
        quota, period = (CGROUP / "cpu.max").read_text().split()
        if quota != "max":
            cores = min(cores, int(quota) / int(period))
    except (OSError, ValueError, ZeroDivisionError):
        return cores, cores * (1 - psutil.cpu_percent(interval=0.1) / 100)
    try:
        start = monotonic()
        before = _usage_usec()
        sleep(0.1)
        used = _usage_usec() - before
        elapsed = monotonic() - start
        if used >= 0 and elapsed > 0:
            return cores, max(0.0, cores - used / (elapsed * 1_000_000))
    except (OSError, ValueError):
        pass
    return cores, None


def _limit(name: str) -> int | None:
    try:
        return int((CGROUP / name).read_text())
    except (ValueError, OSError):
        return None


def _query(command: list[str]) -> list[str]:
    result = subprocess.run(command, timeout=2, check=True, capture_output=True, text=True)
    return result.stdout.splitlines()


def _devices() -> list[GPU] | None:
    if platform.system() == "Darwin" and platform.machine() == "arm64":
        return [GPU(backend="metal")]
    tool = shutil.which("nvidia-smi")
    if not tool:
        if not os.access("/dev/kfd", os.R_OK | os.W_OK):
            return None
        try:
            devices = []
            for total_path in Path("/sys/class/drm").glob("card[0-9]*/device/mem_info_vram_total"):
                total = int(total_path.read_text())
                used = int(total_path.with_name("mem_info_vram_used").read_text())
                devices.append(
                    GPU(backend="rocm", vram_bytes=total, free_vram_bytes=max(0, total - used))
                )
            return devices[:64] or None
        except (ValueError, OSError):
            return None
    mask = os.getenv("CUDA_VISIBLE_DEVICES")
    if mask is not None and mask.strip() in ("", "-1"):
        return []
    try:
        visible = None
        if mask is not None:
            probe = Path(__file__).with_name("cuda_visibility.py")
            visible = set(_query([sys.executable, "-I", str(probe)]))
            if not visible:
                return []
        rows = _query([tool, "--query-gpu=uuid,memory.total,memory.free", "--format=csv,noheader,nounits"])
        return [
            GPU(backend="cuda", vram_bytes=int(total) << 20, free_vram_bytes=int(free) << 20)
            for uuid, total, free in (line.split(",") for line in rows)
            if visible is None or uuid.strip() in visible
        ][:64]
    except (OSError, ValueError, subprocess.SubprocessError):
        return None


def sample(root: Path) -> ResourceSnapshot | None:
    """Optional telemetry must never prevent registration or subsequent updates."""
    try:
        return _sample(root)
    except (OSError, ValueError, psutil.Error) as error:
        logger.warning("Worker resource sampling failed: {}", type(error).__name__)
        return None


def _sample(root: Path) -> ResourceSnapshot:
    """Apply cgroup v2 limits where the kernel exposes them."""
    system = platform.system().lower()
    machine = platform.machine().lower()
    cores = float(psutil.cpu_count() or 1)
    if hasattr(os, "sched_getaffinity"):
        cores = min(cores, len(os.sched_getaffinity(0)))
    cores, available_cores = _cpu(cores)
    memory = psutil.virtual_memory()
    limit = _limit("memory.max")
    ram = memory.total if limit is None else min(memory.total, limit)
    available = memory.available
    if limit is not None:
        current = _limit("memory.current")
        available = None if current is None else min(available, max(0, limit - current))
    disk = shutil.disk_usage(root if root.exists() else root.parent)
    return ResourceSnapshot.model_validate(
        {
            "os": {"darwin": "macos", "linux": "linux", "windows": "windows"}.get(system, "other"),
            "arch": {
                "amd64": "x86_64",
                "x86_64": "x86_64",
                "aarch64": "arm64",
                "arm64": "arm64",
            }.get(machine, "other"),
            "cpu_cores": cores,
            "available_cores": available_cores,
            "ram_bytes": ram,
            "available_ram_bytes": available,
            "disk_bytes": disk.total,
            "free_disk_bytes": disk.free,
            "gpus": _devices(),
        }
    )

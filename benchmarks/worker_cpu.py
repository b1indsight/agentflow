"""Measure the real worker CPU sampling window outside the test suite."""

import argparse
from math import ceil
from statistics import median
from time import perf_counter
from unittest.mock import patch

import psutil

from app.worker import resources


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--samples", type=int, default=20)
    args = parser.parse_args()
    if args.samples < 1:
        parser.error("--samples must be positive")

    cores = float(psutil.cpu_count() or 1)
    timings: dict[str, list[float]] = {}
    with patch.object(psutil, "cpu_percent", wraps=psutil.cpu_percent) as host:
        for index in range(args.samples):
            host.reset_mock()
            start = perf_counter()
            _, available = resources._cpu(cores)
            elapsed = (perf_counter() - start) * 1000
            if available is None:
                parser.error(f"sample {index + 1} unavailable: missing or invalid cgroup CPU usage delta")
            path = "host" if host.called else "cgroup"
            timings.setdefault(path, []).append(elapsed)

    for path, values in timings.items():
        p95 = sorted(values)[ceil(len(values) * 0.95) - 1]
        print(f"{path} samples={len(values)} median={median(values):.2f}ms p95={p95:.2f}ms")


if __name__ == "__main__":
    main()

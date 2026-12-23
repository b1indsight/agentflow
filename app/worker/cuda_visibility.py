"""Query CUDA in a short-lived process so driver initialization cannot stall the worker."""

import ctypes
import sys
from uuid import UUID


def main() -> None:
    # CUDA interprets ordinal masks in driver order, which can differ from NVML order.
    driver = ctypes.CDLL("nvcuda.dll" if sys.platform == "win32" else "libcuda.so.1")
    count = ctypes.c_int()
    if driver.cuInit(0) or driver.cuDeviceGetCount(ctypes.byref(count)):
        raise SystemExit(1)
    for ordinal in range(min(count.value, 64)):
        device = ctypes.c_int()
        identifier = ctypes.create_string_buffer(16)
        if driver.cuDeviceGet(ctypes.byref(device), ordinal) or driver.cuDeviceGetUuid_v2(identifier, device):
            raise SystemExit(1)
        print(f"GPU-{UUID(bytes=identifier.raw)}")


if __name__ == "__main__":
    main()

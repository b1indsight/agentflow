"""Run the process smoke test with the same CPU input as in-process workers."""

from app.worker import resources


def fixed_cpu(cores: float) -> tuple[float, float]:
    return cores, cores / 2


if __name__ == "__main__":
    from app.cli import app

    resources._cpu = fixed_cpu
    app()

"""Measure the snapshot CLI and concurrent scheduler claims on a disposable schema."""

import argparse
import os
import resource
import subprocess
import sys
from contextlib import closing
from math import ceil
from pathlib import Path
from statistics import median
from tempfile import TemporaryDirectory
from time import perf_counter, sleep
from uuid import uuid4

from psycopg.conninfo import make_conninfo

from app.controler.workflow.job_scheduling import JobSchedulingService
from app.domain.models import JobKind
from app.persistence.database import Database
from app.persistence.store import Store
from tests.database_fixtures import temporary_schema
from tests.flow_fixtures import enqueue_job
from tests.workspace_fixtures import register_worker


def seed(store: Store, count: int) -> None:
    """Keep the real triggers and indexes, with one Attempt and one completed Job per archive."""
    with store.database.transaction() as tx:
        tx.exec("""
            INSERT INTO flows(trace_id,repo,issue_number,state,archive_reason,archived_at,created_at,updated_at)
            SELECT lpad(to_hex(n),32,'0'),'old/repo',n,'archived','succeeded',now(),now(),now() FROM generate_series(1,%s) n
        """, (count,))
        tx.exec("INSERT INTO attempts(flow_id,created_at,updated_at) SELECT id,now(),now() FROM flows")
        tx.exec("UPDATE flows f SET current_attempt_id=a.id FROM attempts a WHERE a.flow_id=f.id")
        tx.exec("""
            INSERT INTO jobs(trace_id,flow_id,attempt_id,kind,state,created_at,updated_at)
            SELECT trace_id,id,current_attempt_id,'initial','done',now(),now() FROM flows
        """)
    for name in ("flows", "attempts", "jobs", "console_activity", "console_flows"):
        store.database.exec(f"ANALYZE {name}")
    flow = store.flows.create_flow("active/repo", 1, 1)
    register_worker(store, "bench", repo=flow.repo)
    enqueue_job(store, flow.id, JobKind.INITIAL)


def claim(store: Store) -> float:
    """Time only the scheduling transaction, restoring the same queue between samples."""
    scheduler = JobSchedulingService(store.database)
    token = uuid4().hex
    start = perf_counter()
    job = scheduler.assign_job("bench", token)
    elapsed = (perf_counter() - start) * 1000
    if job is None or not store.assignments.requeue_assignment(job.id, "bench", token):
        raise RuntimeError("expected claim and requeue")
    return elapsed


def measure(store: Store, directory: Path, samples: int) -> None:
    claim(store)  # Bind the slot before either sample.
    baseline = [claim(store) for _ in range(samples)]
    target = directory / "state.jsonl"
    concurrent: list[float] = []
    name = f"snapshot-{uuid4().hex}"
    url = make_conninfo(store.database.database_url, application_name=name)
    reading = "SELECT 1 FROM pg_stat_activity WHERE application_name=%s AND backend_xmin IS NOT NULL"
    start = perf_counter()
    with subprocess.Popen(
        [sys.executable, "-m", "app.cli", "snapshot", "take", "--output", str(target)],
        env={**os.environ, "AGENTFLOW_DATABASE_URL": url},
    ) as process:
        # Count only samples bracketed by an open snapshot on the CLI connection.
        while process.poll() is None and not store.database.exists(reading, (name,)):
            sleep(0.005)
        while len(concurrent) < samples and process.poll() is None:
            ms = claim(store)
            if not store.database.exists(reading, (name,)):
                break
            concurrent.append(ms)
        if process.wait() or len(concurrent) < samples:
            raise RuntimeError("failed capture or insufficient overlap, increase --archives")
    seconds = perf_counter() - start
    peak = resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss
    mib = peak / (1024**2 if sys.platform == "darwin" else 1024)
    print(f"take={seconds:.3f}s peak_rss={mib:.1f}MiB bytes={target.stat().st_size}")
    for label, values in (("baseline", baseline), ("during", concurrent)):
        p95 = sorted(values)[ceil(0.95 * samples) - 1]
        print(f"{label} claims={samples} median={median(values):.2f}ms p95={p95:.2f}ms")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archives", type=int, default=20000)
    parser.add_argument("--samples", type=int, default=20)
    args = parser.parse_args()
    if min(args.archives, args.samples) < 1:
        parser.error("positive sample sizes required")
    with (closing(Database(os.environ["AGENTFLOW_TEST_DATABASE_URL"])) as admin,
          temporary_schema(admin) as db, closing(Store(db.database_url)) as store,
          TemporaryDirectory() as directory):
        db.init_db()
        seed(store, args.archives)
        measure(store, Path(directory), args.samples)


if __name__ == "__main__":
    main()

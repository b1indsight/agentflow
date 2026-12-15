"""Opt-in local fixture drill, never a production backup/deployment command.

Run with `uv run python -m scripts.smoke.recovery --help`. It creates and restores
only its own random PostgreSQL schema and leaves evidence/resources for inspection.
"""
from __future__ import annotations

import argparse
import asyncio
import hashlib
import ipaddress
import json
import os
import re
import subprocess
import tarfile
import time
from datetime import UTC, datetime
from pathlib import Path
from uuid import uuid4

import psycopg
from psycopg import sql
from psycopg.conninfo import conninfo_to_dict, make_conninfo
from pydantic import SecretStr

from app.contracts.protocol.common import PROTOCOL_VERSION
from app.contracts.protocol.execution import AssignmentArguments, CodingTask
from app.controler.workflow.creation import FlowService
from app.domain.models import FlowState, JobKind, JobState, PushCapability
from app.persistence.database import required
from app.persistence.jobs import JobStore
from app.persistence.store import Store
from app.worker.runtime import WorkerRootLock
from app.worker.state.database import WorkerRootMismatch
from app.worker.state.execution import ExecutionState
from app.worker.workspace.workspaces import RepositoryWorkspaces

FILES = {'database.dump', 'worker.tar.gz'}


def freeze_connection(conn: psycopg.Connection) -> tuple[dict[str, str], dict[str, str]]:
    """Flatten libpq's resolved defaults/service/URL into one private tool environment.

    Use libpq's own environment mapping, not a hand-maintained subset. Refuse options
    that cannot be passed this way before creating fixture resources; never put secrets
    in command arguments or reports. Pin the actual loopback peer for every connection.
    """
    peer = conn.info.hostaddr
    if not ipaddress.ip_address(peer).is_loopback:
        raise ValueError('resolved database peer must be loopback')
    params: dict[str, str] = {}
    env = dict(os.environ)
    for option in psycopg.pq.Conninfo.get_defaults():
        if option.envvar:
            env.pop(option.envvar.decode(), None)
    for option in conn.pgconn.info:
        key = option.keyword.decode()
        if option.val is None or key == 'service':
            continue
        if not option.envvar:
            if option.val:
                raise ValueError(f'connection option has no safe tool environment mapping: {key}')
            continue
        value = option.val.decode()
        params[key] = value
        env[option.envvar.decode()] = value
    params['hostaddr'] = env['PGHOSTADDR'] = peer
    return params, env


def digest(path: Path) -> str:
    with path.open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


def verify_bundle(path: Path) -> dict:
    """Reject incomplete, relocated or corrupted fixture artifacts before restore.

    Hashes detect corruption, not malicious replacement of both data and manifest.
    Trust the private backup store; never restore an untrusted PostgreSQL archive.
    """
    manifest_path = path / 'manifest.json'
    if manifest_path.is_symlink():
        raise ValueError('manifest must be a regular file')
    try:
        manifest = json.loads(manifest_path.read_text())
        valid = (manifest['format'] == 1 and manifest['scope'] == 'isolated-fixture'
                 and manifest['complete'] is True and manifest['revision']
                 and manifest['backup_id'] and manifest['created_at']
                 and manifest['protocol'] == PROTOCOL_VERSION
                 and re.fullmatch(r'recovery_[a-z0-9_]+', manifest['schema'])
                 and manifest['worker']['id']
                 and len(manifest['worker']['root_identity']) == 3
                 and manifest['steps'] == {'stopped': True, 'dumped': True, 'archived': True}
                 and set(manifest['files']) == FILES)
        if not valid:
            raise ValueError('incomplete or incompatible manifest')
        for name, expected in manifest['files'].items():
            target = path / name
            if target.is_symlink() or not target.is_file() or digest(target) != expected:
                raise ValueError('missing or corrupt backup artifact')
    except (OSError, KeyError, TypeError, json.JSONDecodeError) as exc:
        raise ValueError('invalid backup bundle') from exc
    return manifest


def drill(work: Path, postgres_bin: Path, revision: str) -> dict:
    """Create a synthetic active assignment, cold-copy, restore and prove blocking."""
    base = os.environ.get('AGENTFLOW_TEST_DATABASE_URL', '')
    requested = conninfo_to_dict(base)
    if (
        requested.get("host") not in {"127.0.0.1", "::1", "localhost"}
        or not requested.get("dbname")
        or requested.get("service")
        or requested.get("options")
        or requested.get("hostaddr")
    ):
        raise ValueError('explicit loopback test database URL without overrides required')
    # Fail before creating data when the operator supplied unavailable/mismatched tools.
    versions = {}
    for tool in ('pg_dump', 'pg_restore'):
        versions[tool] = subprocess.check_output([str(postgres_bin / tool), '--version'], text=True).strip()
    with psycopg.connect(base) as conn:
        major = conn.info.server_version // 10000
        options, env = freeze_connection(conn)
    base = make_conninfo(**options)
    if any(f'PostgreSQL) {major}.' not in v for v in versions.values()):
        raise ValueError('dump/restore tools must match the server major version')
    os.umask(0o077)
    work.mkdir(mode=0o700, parents=False, exist_ok=False)
    schema = 'recovery_' + uuid4().hex
    (work / 'resources.json').write_text(json.dumps({'schema': schema, 'scope': 'isolated-fixture'}))
    with psycopg.connect(base, autocommit=True) as conn:
        conn.execute(sql.SQL('CREATE SCHEMA {}').format(sql.Identifier(schema)))
    scoped = make_conninfo(base, options=f"{options.get('options', '')} -c search_path={schema}".strip())
    root, home, backup = work / 'live/root', work / 'live/home', work / 'backup'
    for path in (root, home, backup):
        path.mkdir(mode=0o700, parents=True)
    (home / 'fake-session').write_text('fixture-only-no-auth')
    store = Store(scoped)
    root_lock = WorkerRootLock(root, 'fixture-worker')
    try:
        root_lock.acquire()
        store.init_db()
        flow = required(FlowService(store.database).create_flow('fixture/no-network', 1, 1))
        attempt_id = flow.required_attempt_id
        pool = RepositoryWorkspaces(root, 'fixture-worker')
        default = pool.initialize()
        store.workers.worker_connected(
            'fixture-worker', PROTOCOL_VERSION, 'fixture-epoch',
            workspace=default.workspace, repo_workspace_limit=pool.limit, coding_agent='codex',
        )
        # Provision real empty directories without Git/network access before claiming one.
        for item in asyncio.run(pool.provision(flow.repo)):
            if not store.workers.report_workspace('fixture-worker', 'fixture-epoch', item):
                raise RuntimeError('fixture inventory rejected')
        init_job = store.assignments.assign_job('fixture-worker', 'fixture-init', 'fixture-epoch')
        if (init_job is None or not store.assignments.finish_assignment(
                init_job.id, 'fixture-worker', 'fixture-init', JobState.DONE, 'fixture-epoch')):
            raise RuntimeError('fixture workspace initialization failed')
        with store.flows.locked(flow.id) as ctx:
            JobStore(ctx.database).enqueue_job(required(ctx.flow), JobKind.CODING)
        job = store.assignments.assign_job('fixture-worker', 'fixture-token', 'fixture-epoch')
        if job is None or job.workspace is None or job.generation is None:
            raise RuntimeError('fixture assignment failed')
        if not store.assignments.start_assignment(job.id, attempt_id, 'fixture-worker', 'fixture-token', 'fixture-epoch'):
            raise RuntimeError('fixture start failed')
        expected_flow = store.flows.get_flow(flow.id)
        if expected_flow is None or expected_flow.state is not FlowState.RUNNING:
            raise RuntimeError('fixture flow did not enter running')
        expected_workspaces = store.workers.list_workspaces('fixture-worker')
        expected_binding = store.flows.get_flow_execution(flow.id)
        if expected_binding is None or expected_binding.released_at is not None:
            raise RuntimeError('fixture workspace binding missing')
        store.webhooks.receive('fixture-delivery', 'ping', {}, 'a' * 64)
        journal = ExecutionState(root, flow.id)
        journal.record_received(AssignmentArguments(
            job_id=job.id, flow_id=flow.id, assignment_token='fixture-token',
            workspace=job.workspace, generation=job.generation,
            secret=PushCapability(
                token=SecretStr('fixture-not-a-credential'), repository=flow.repo,
                expires_at=datetime.now(UTC), bot_login='fixture[bot]', bot_user_id=1),
            task=CodingTask(
                flow_id=flow.id, attempt_id=attempt_id, repo=flow.repo,
                issue_number=1, task_content='fixture-only', branch='feat/fixture', base_branch='main',
            ),
        ))
        original = journal.record_started()
    finally:
        root_lock.release()
        store.close()
    # No serve, worker, executor or GitHub client is started by this fixture.

    def pg(tool: str, *args: str) -> None:
        # Do not copy database credentials to argv or relay stderr into CI logs.
        result = subprocess.run([str(postgres_bin / tool), *args], env=env,
                                capture_output=True, timeout=120, check=False)
        if result.returncode:
            raise RuntimeError(f'{tool} failed; inspect the isolated test database')

    pg('pg_dump', '--format=custom', '--no-owner', '--no-acl', '--schema', schema,
       '--file', str(backup / 'database.dump'))
    with tarfile.open(backup / 'worker.tar.gz', 'w:gz') as archive:
        archive.add(root, arcname='root')
        archive.add(home, arcname='home')
    manifest = {'format': 1, 'scope': 'isolated-fixture', 'complete': True, 'backup_id': schema,
                    'created_at': datetime.now(UTC).isoformat(), 'revision': revision,
                    'protocol': PROTOCOL_VERSION, 'schema': schema,
                    'worker': {'id': 'fixture-worker', 'root_identity': original.root_identity},
                    'steps': {'stopped': True, 'dumped': True, 'archived': True},
                    'files': {name: digest(backup / name) for name in sorted(FILES)}}
    (backup / 'manifest.json').write_text(json.dumps(manifest, indent=2))
    verify_bundle(backup)
    started = time.monotonic()
    # This identifier was minted by this process, never accepted from input/manifest.
    with psycopg.connect(base, autocommit=True) as conn:
        conn.execute(sql.SQL('DROP SCHEMA {} CASCADE').format(sql.Identifier(schema)))
    pg('pg_restore', '--dbname', make_conninfo(dbname=options['dbname']), '--exit-on-error', '--single-transaction',
       '--no-owner', '--no-acl', str(backup / 'database.dump'))
    restored = Store(scoped)
    try:
        restored_job = restored.jobs.get_job(job.id)
        binding = restored.flows.get_flow_execution(flow.id)
        if (restored.flows.get_flow(flow.id) != expected_flow or not restored_job
                or restored_job.assignment_token != 'fixture-token'
                or (restored_job.workspace, restored_job.generation) != (job.workspace, job.generation)
                or binding != expected_binding
                or restored.workers.list_workspaces('fixture-worker') != expected_workspaces
                or len(restored.webhooks.list()) != 1):
            raise RuntimeError('restored database facts differ from fixture')
    finally:
        restored.close()
    destination = work / 'restored'
    destination.mkdir(mode=0o700)
    with tarfile.open(backup / 'worker.tar.gz') as archive:
        archive.extractall(destination, filter='data')
    if (destination / 'home/fake-session').read_text() != 'fixture-only-no-auth':
        raise RuntimeError('HOME restore mismatch')
    if ExecutionState(root, flow.id).load() != original:
        raise RuntimeError('original journal changed')
    try:
        ExecutionState(destination / 'root', flow.id).load()
    except WorkerRootMismatch:
        pass
    else:
        raise RuntimeError('copied root incorrectly accepted execution identity')
    report = {'scope': 'isolated-fixture', 'schema': schema, 'revision': revision,
                  'protocol': PROTOCOL_VERSION, 'tools': versions,
                  'database_restore': 'passed', 'home_restore': 'passed',
                  'original_journal': 'unchanged', 'copied_root': 'blocked_as_expected',
                  'fixture_restore_seconds': round(time.monotonic() - started, 3),
                  'active_flow_recovery': 'NOT_VALIDATED', 'github_side_effects': 'NOT_EXECUTED'}
    (work / 'report.json').write_text(json.dumps(report, indent=2))
    return report


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--run', action='store_true', help='authorize only a newly created local fixture schema')
    parser.add_argument('--work-dir', type=Path, required=True, help='fresh private directory; parent must exist')
    parser.add_argument('--postgres-bin', type=Path, required=True)
    parser.add_argument('--revision', required=True)
    args = parser.parse_args()
    if not args.run:
        parser.error('--run is required; no operation performed')
    print(json.dumps(drill(args.work_dir.resolve(), args.postgres_bin.resolve(), args.revision), indent=2))


if __name__ == '__main__':
    main()

# 租约到期，什么时候可以把 Job 重新排队？

Worker 在 10:00 断线，10:01 租约到期，10:05 恢复期限也过了。能否让另一个 Worker 重做，取决于控制端是否已经授权过执行。推送可能已完成，启动通知却还在路上。

## 按顺序判断

[恢复策略](../../app/domain/recovery_policy.py)从锁内读取的 Job 事实得出以下决定，采用第一个符合的条件。

| 条件 | 决定 |
| --- | --- |
| 已收到结果 | `KEEP`，交给结果处理流程。 |
| 没有启动记录、没有派发授权、没有待确认停止，而且租约已到期 | `REQUEUE`，可以重新排队。 |
| 未设恢复期限或尚未到期 | `KEEP`，维持原分配。 |
| 已经启动或已授权派发 | `BLOCKED`，记录无法确认执行状态的原因，保留归属。 |
| 其余情况 | `KEEP`。例如，停止仍在等待确认。 |

[表结构](../../app/persistence/schema.py)里仍能看到 `flow_executions.recovery_deadline`。这是保留的兼容列。上表使用 Job 的期限，不能按旧方案删除列或靠修改执行记录释放工作区。

## 只改变派发授权，比较两次结果

在仓库根目录用 `uv run python` 执行。两次检查的租约和恢复期限完全相同。

```python
from datetime import datetime, timedelta, timezone
from app.domain.recovery_policy import JobRecoveryFacts, RecoveryAction, decide_job_recovery

start = datetime(2026, 1, 1, 10, tzinfo=timezone.utc)
job = JobRecoveryFacts(id=7, flow_id=42, lease_expires_at=start + timedelta(minutes=1),
                       recovery_deadline=start + timedelta(minutes=5))
sent = job.model_copy(update={"dispatch_authorized_at": start})
now = start + timedelta(minutes=5)
assert decide_job_recovery(job, now) == RecoveryAction.REQUEUE
assert decide_job_recovery(sent, now) == RecoveryAction.BLOCKED
```

## 如何验证

在仓库根目录按[本地验证说明](../verification/README.md)配置独立测试库。检查输出中的跳过原因，确认目标场景实际执行。

```sh
uv run pytest -q -rs tests/test_recovery_decisions.py tests/test_cancel_drain.py tests/test_archive_recovery.py
```

再检查停止请求在途和结果先到两种情况。超时诊断本身不能证明旧执行器已停止。

## 历史依据

[重写前的方案与取舍](https://github.com/b1indsight/agentflow/blob/870a9bf35d6f2f4883f3f31d0f88108d96477d3b/docs/plan/remove-unused-recovery-deadlines.md)

# 工作端掉线后，怎样避免重复执行？

Worker A 推送了 CSV 修改，控制端在收到确认前重启。先保留 A 的执行现场，记录 Flow ID、Attempt、Job 和工作区代次。即使另一台机器能克隆同一仓库，也未必有原执行日志或尚未提交的文件。

## 场景一：保留原工作端，让它重新连接

恢复连接后查看任务活动和原目录。先判断哪一方已经留下了持久记录。

| 最后能确认的动作 | 预期恢复方式 |
| --- | --- |
| 已领取，尚未授权派发，也未启动 | 租约到期且没有待确认停止时，才可能重新入队。 |
| 已授权派发，启动通知未到 | 保留占用，核对原 Worker。超过恢复期限仍无法确认时会阻塞。 |
| Worker 已保存终态，控制端尚未收妥 | 原 Worker 重传同一结果。检查是否沿用原分配与结果身份。 |
| 控制端已经保存结果 | 检查结果应用和远端操作。必要时重放确认，避免再次启动编码。 |

[控制端替换测试](../../tests/test_remote_e2e.py#L845)在准备工作区时断开连接。恢复后原任务只完成一次。判断依据见[恢复期限](../plan/remove-unused-recovery-deadlines.md)。

### 合并后如何回收工作区

先核对合并属于哪个 Attempt，再看旧执行是否仍能写入。PR 归档、收到结果和旧进程停止是三个不同的信号。等待停止时，其他独立工作区仍可能接单。若新代次已经接管，迟到的旧回执不能清理新目录。[工作区交接](../plan/workspace-lifecycle-and-cleanup.md)

### 同一 worker ID 迁移到新目录

1. 停止旧进程和子进程，关闭旧副本自动重启。两份目录上的本地锁不能互相阻止启动。
2. 按[冷备份流程](../operations/backup-restore.md)恢复完整根目录和需要的会话数据，核对清单和 Git worktree 指向。外部绝对路径不会自动改写。
3. 使用原身份、凭据和新根目录启动唯一实例。确认工作区标识、代次与原任务一致。目录为空或身份不符时，停止操作并核对备份。
4. 若旧结果已经生成且原分配仍有效，应看到同一份结果完成确认。保留未提交文件，核对后续修订进入恢复后的目录。[迁移验证](../plan/worker-restart-machine-id-check.md)

## 场景二：准备维护，先停止接新任务

在控制端先运行 `agentflow workers` 核对 ID。计划维护时才执行 `agentflow worker-drain <worker_id>`，再查一次列表。排空会阻止接收新 Flow，已有绑定仍可能需要修订或收尾。等这些工作完成后再停机。机器恢复后用 `agentflow worker-drain <worker_id> --undo` 恢复接单。

若目的是结束任务，按[取消与停止确认](../operations/cancel-drain.md)操作。首次准备尚未派发时可能没有写入者。修订准备期间则要检查上一个实际派发的任务。取消不能撤销已经发出的评论或提交。

## 如何验证

在仓库根目录按[本地验证说明](../verification/README.md)配置独立测试库。检查输出中的跳过原因，确认目标场景实际执行。

```sh
uv run pytest -q -rs tests/test_cancel_drain.py tests/test_stop_protocol.py tests/test_archive_worker_recovery.py tests/test_remote_e2e.py
```

区分未接单、已停止、仍待核实三种情况。停止回执丢失后应能重放，原执行还活着时不能凭超时释放目录。

## 历史依据

[重写前的说明](https://github.com/b1indsight/agentflow/blob/870a9bf35d6f2f4883f3f31d0f88108d96477d3b/docs/feature-walkthroughs/recovery.md)
